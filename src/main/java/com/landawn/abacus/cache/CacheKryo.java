/*
 * Copyright (C) 2015 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.cache;

import java.io.OutputStream;
import java.lang.reflect.Array;
import java.sql.Timestamp;
import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.UUID;

import com.esotericsoftware.kryo.ClassResolver;
import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.KryoException;
import com.esotericsoftware.kryo.KryoSerializable;
import com.esotericsoftware.kryo.Registration;
import com.esotericsoftware.kryo.Serializer;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import com.esotericsoftware.kryo.serializers.DefaultArraySerializers;
import com.esotericsoftware.kryo.serializers.DefaultSerializers;
import com.esotericsoftware.kryo.serializers.ImmutableSerializer;
import com.esotericsoftware.kryo.serializers.TimeSerializers;
import com.landawn.abacus.parser.KryoParser;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.util.N;

/** Shared cache wire conventions. Load only after checking that the optional Kryo dependency is available. */
final class CacheKryo {
    // Valid Kryo encoding of a null root reference; probing with it triggers Kryo instance
    // initialization (and any registration-ID conflict) without allocating user objects.
    private static final byte[] NULL_PAYLOAD = { 0 };
    private static final OutputStream DISCARD = OutputStream.nullOutputStream();

    private static volatile KryoParser shared;

    private CacheKryo() {
    }

    /**
     * Each parser retains its own pool of Kryo instances and their class registrations. Reuse
     * one pool for all built-in codecs. Keep initialization lazy so a caller-supplied parser
     * can use {@link #decode} independently, and check Kryo availability before calling this.
     */
    static KryoParser sharedParser() {
        KryoParser parser = shared;
        if (parser == null) {
            // Registration validation can fail. Keep that exception visible and allow a
            // corrected configuration to retry instead of poisoning a static initializer.
            synchronized (CacheKryo.class) {
                parser = shared;
                if (parser == null) {
                    parser = createParser();
                    shared = parser;
                }
            }
        }
        return parser;
    }

    static KryoParser createParser() {
        final KryoParser parser = ParserFactory.createKryoParser();
        final Registrations existing = new Registrations();
        parser.serialize(existing, null, DISCARD);
        if (existing.timestampId >= 0) {
            parser.register(Timestamp.class, new CacheTimestampSerializer(), existing.timestampId);
        } else if (existing.defaultTimestamp) {
            parser.register(Timestamp.class, new CacheTimestampSerializer());
        }
        if (existing.uuidId >= 0) {
            // FieldSerializer cannot access UUID's private fields on a modular JDK.
            parser.register(UUID.class, new CacheUuidSerializer(), existing.uuidId);
        }
        if (existing.zonedDateTimeId >= 0) {
            parser.register(ZonedDateTime.class, new CacheZonedDateTimeSerializer(), existing.zonedDateTimeId);
        } else if (existing.defaultZonedDateTime) {
            parser.register(ZonedDateTime.class, new CacheZonedDateTimeSerializer());
        }
        return parser;
    }

    /**
     * The typed off-heap encoding omits the class header but includes the element count.
     * Both the native region and abacus-common's ByteArrayOutputStream must hold the body.
     * Pass the length separately so even very large arrays can be checked without copying them.
     */
    static boolean exceedsOffHeapArrayLimit(final KryoParser parser, final Class<?> type, final int length, final long capacityInBytes) {
        // ByteArrayOutputStream.ensureCapacity uses abacus-common's package-private MAX_ARRAY_SIZE.
        final long limit = Math.min(capacityInBytes, Integer.MAX_VALUE - 8L);
        final long maxElementBytes = limit - Output.varIntLength(length + 1, true);
        return fixedArrayPayloadSize(parser, type, length, maxElementBytes + 1) > 0;
    }

    /**
     * KryoParser refreshes its pooled instances on global registration changes. Check the
     * current serializer for each large array. A cached header could reject a compressed
     * value that actually fits. Return zero for small, variable-width or custom encodings.
     */
    static long fixedArrayPayloadSize(final KryoParser parser, final Object array, final long minimumBytes) {
        return fixedArrayPayloadSize(parser, array.getClass(), Array.getLength(array), minimumBytes);
    }

    private static long fixedArrayPayloadSize(final KryoParser parser, final Class<?> type, final int length, final long minimumBytes) {
        // Stock int[] and long[] use variable-length integers and must stay on the streaming path.
        if (type == byte[].class) {
            return payloadSize(parser, minimumBytes, type, DefaultArraySerializers.ByteArraySerializer.class, length, 1);
        } else if (type == boolean[].class) {
            return payloadSize(parser, minimumBytes, type, DefaultArraySerializers.BooleanArraySerializer.class, length, 1);
        } else if (type == char[].class) {
            return payloadSize(parser, minimumBytes, type, DefaultArraySerializers.CharArraySerializer.class, length, Character.BYTES);
        } else if (type == short[].class) {
            return payloadSize(parser, minimumBytes, type, DefaultArraySerializers.ShortArraySerializer.class, length, Short.BYTES);
        } else if (type == float[].class) {
            return payloadSize(parser, minimumBytes, type, DefaultArraySerializers.FloatArraySerializer.class, length, Float.BYTES);
        } else if (type == double[].class) {
            return payloadSize(parser, minimumBytes, type, DefaultArraySerializers.DoubleArraySerializer.class, length, Double.BYTES);
        }
        return 0;
    }

    private static long payloadSize(final KryoParser parser, final long minimumBytes, final Class<?> type, final Class<?> serializer, final int length,
            final int width) {
        // A large primitive array can exceed the int-sized payload budget before the header is added.
        final long bytes = (long) length * width;
        if (bytes < minimumBytes) {
            return 0;
        }
        final ArrayHeader header = new ArrayHeader(type, serializer);
        parser.serialize(header, null, DISCARD);
        // Kryo prefixes the element count (plus one for nullability), not the byte count.
        return header.size == 0 ? 0 : header.size + Output.varIntLength(length + 1, true) + bytes;
    }

    private interface RegistrationProbe extends KryoSerializable {
        @Override
        default void read(final Kryo kryo, final Input input) {
            throw new KryoException("Cache registration metadata cannot be read as a cache value");
        }
    }

    private static final class ArrayHeader implements RegistrationProbe {
        private final Class<?> type;
        private final Class<?> serializer;
        private long size;

        ArrayHeader(final Class<?> type, final Class<?> serializer) {
            this.type = type;
            this.serializer = serializer;
        }

        @Override
        public void write(final Kryo kryo, final Output output) {
            final Registration registration = kryo.getClassResolver().getRegistration(type);
            if (registration != null && registration.getId() >= 0 && registration.getSerializer().getClass() == serializer) {
                final long start = output.total();
                kryo.writeClass(output, type);
                size = output.total() - start;
            }
        }
    }

    /**
     * A local Kryo registration can silently replace an application's serializer at the same
     * wire ID. KryoParser has no registry accessor, so inspect the configured resolver once,
     * via Kryo's serialization callback, before installing defaults. The bytes are discarded.
     * Looking up the class on the resolver avoids implicitly registering it.
     */
    private static final class Registrations implements RegistrationProbe {
        private boolean defaultTimestamp;
        private boolean defaultZonedDateTime;
        private int timestampId = -1;
        private int uuidId = -1;
        private int zonedDateTimeId = -1;

        @Override
        public void write(final Kryo kryo, final Output output) {
            final ClassResolver resolver = kryo.getClassResolver();
            final Registration timestamp = resolver.getRegistration(Timestamp.class);
            if (timestamp == null) {
                // If an application displaced Timestamp from its built-in ID, assign a stable
                // explicit ID instead of an automatic one that shifts with unrelated global registrations.
                timestampId = nextFreeId(resolver, 16_380);
            } else if (timestamp.getSerializer().getClass() == DefaultSerializers.DateSerializer.class) {
                defaultTimestamp = true;
            }
            if (resolver.getRegistration(UUID.class) == null) {
                // An automatic ID moves whenever an unrelated class is registered globally.
                // Start at the last two-byte class tag (Kryo adds two), skipping IDs the
                // application already owns. No global registrations are changed.
                uuidId = nextFreeId(resolver, 16_381);
            }
            final Registration zonedDateTime = resolver.getRegistration(ZonedDateTime.class);
            if (zonedDateTime == null) {
                // A displaced type otherwise falls back to Kryo's lossy serializer. The new registration
                // also reads legacy class-name headers, which Kryo resolves by type.
                zonedDateTimeId = nextFreeId(resolver, 16_382);
            } else {
                defaultZonedDateTime = zonedDateTime.getSerializer().getClass() == TimeSerializers.ZonedDateTimeSerializer.class;
            }
        }

        private int nextFreeId(final ClassResolver resolver, final int startId) {
            int id = startId;
            // IDs chosen earlier in this probe have not yet been registered on the parser.
            while (id == timestampId || id == uuidId || resolver.getRegistration(id) != null) {
                id++;
            }
            return id;
        }
    }

    /** Checks a class-tagged payload before a distributed write. Typed off-heap values may have no body. */
    static byte[] requireNonEmptyPayload(final byte[] payload) {
        // Even null has a Kryo tag. A serializer can rewind Output and erase the tag,
        // producing an empty value that both distributed readers interpret as null.
        if (payload.length == 0) {
            throw new KryoException("Kryo serialization produced an empty payload without a class or null tag");
        }
        return payload;
    }

    static <T> T decode(final KryoParser parser, final byte[] bytes, final String encoding) {
        N.checkArgNotNull(bytes, cs.bytes);
        try {
            return parser.decode(bytes);
        } catch (final IllegalArgumentException e) {
            // Kryo built-in serializers (e.g. BigIntegerSerializer, CollectionSerializer, MapSerializer)
            // can throw IllegalArgumentException / NumberFormatException on corrupt or foreign bytes.
            // Distinguish genuine parser registration-ID conflicts (which must propagate) from bad payloads.
            if (hasRegistrationConflict(parser)) {
                throw e;
            }
            throw new KryoException("Cannot decode the cached bytes as a Kryo payload (" + e.getMessage() + "): the entry may be corrupt or was not written by "
                    + encoding + " (e.g. an incr/decr counter)", e);
        } catch (final NoClassDefFoundError | IncompatibleClassChangeError e) {
            // A foreign payload can name a missing class or make ReflectASM construct an abstract
            // class (e.g. the digits of a native counter). Other linkage failures such as missing
            // methods or fields indicate application incompatibilities and must remain visible.
            if (e instanceof IncompatibleClassChangeError && e.getClass() != IncompatibleClassChangeError.class && !(e instanceof InstantiationError)) {
                throw e;
            }

            throw new KryoException("Cannot decode the cached bytes as a Kryo payload (" + e.getMessage() + "): either the entry was not written by " + encoding
                    + " (e.g. an incr/decr counter), or a class used while decoding is missing or binary-incompatible with the code that uses it", e);
        }
    }

    private static boolean hasRegistrationConflict(final KryoParser parser) {
        try {
            parser.decode(NULL_PAYLOAD);
            return false;
        } catch (final IllegalArgumentException ignored) {
            return true;
        } catch (final RuntimeException ignored) {
            return false;
        }
    }

    /**
     * Kryo's default DateSerializer writes only a variable-length millisecond count. A two-byte
     * encoding of zero (80 00 in hex) is never emitted by writeVarLong, even for negative dates.
     * It introduces a precise timestamp without consuming a byte from the next field when reading
     * an old payload. Input.total() tracks the position across stream buffer refills.
     */
    private static final class CacheTimestampSerializer extends Serializer<Timestamp> {
        @Override
        public void write(final Kryo kryo, final Output output, final Timestamp value) {
            final long millis = value.getTime();
            final int nanos = value.getNanos();
            final int fractionMillis = nanos / 1_000_000;
            if (nanos % 1_000_000 == 0 && Math.floorMod(millis, 1000) == fractionMillis) {
                output.writeVarLong(millis, true);
                return;
            }

            output.writeByte(0x80);
            output.writeByte(0);
            // setNanos can move getTime() past Long.MAX_VALUE or Long.MIN_VALUE. The middle
            // of either boundary second is representable, so restore that second first.
            output.writeVarLong(millis - fractionMillis + 500, true);
            output.writeVarInt(nanos, true);
        }

        @Override
        public Timestamp read(final Kryo kryo, final Input input, final Class<? extends Timestamp> type) {
            final long start = input.total();
            final long millis = input.readVarLong(true);
            if (millis != 0 || input.total() - start != 2) {
                return new Timestamp(millis);
            }

            // Marker payloads always use the midpoint, including at both long boundaries.
            // Accepting arbitrary milliseconds here can silently shift a damaged value.
            final long midpoint = input.readVarLong(true);
            if (Math.floorMod(midpoint, 1000) != 500) {
                throw new KryoException("Invalid timestamp midpoint: " + midpoint);
            }
            final int nanos = input.readVarInt(true);
            if (nanos < 0 || nanos > 999_999_999) {
                throw new KryoException("Invalid timestamp nanoseconds: " + nanos);
            }
            final Timestamp value = new Timestamp(midpoint);
            value.setNanos(nanos);
            return value;
        }

        @Override
        public Timestamp copy(final Kryo kryo, final Timestamp original) {
            final long millis = original.getTime();
            final int nanos = original.getNanos();
            final Timestamp copy = new Timestamp(millis - (nanos / 1_000_000) + 500);
            copy.setNanos(nanos);
            return copy;
        }
    }

    /**
     * Legacy writers with reflective access used Kryo's FieldSerializer. It writes the fields
     * in alphabetical order as signed varints. Kryo's UUIDSerializer reverses that order and
     * reads fixed-width longs, silently corrupting UUIDs in existing name-based payloads.
     */
    private static final class CacheUuidSerializer extends ImmutableSerializer<UUID> {
        @Override
        public void write(final Kryo kryo, final Output output, final UUID value) {
            output.writeVarLong(value.getLeastSignificantBits(), false);
            output.writeVarLong(value.getMostSignificantBits(), false);
        }

        @Override
        public UUID read(final Kryo kryo, final Input input, final Class<? extends UUID> type) {
            final long least = input.readVarLong(false);
            return new UUID(input.readVarLong(false), least);
        }
    }

    /**
     * Kryo's ZonedDateTimeSerializer omits the offset. When clocks go back, one local time occurs
     * twice, and Kryo reads the later occurrence as the earlier one, typically an hour off. Keep
     * its bytes for every value they restore. For a later occurrence, write a null zone ID, which
     * Kryo never emits here, then the offset and the real zone ID. A reader without this serializer
     * fails on the null instead of returning the wrong instant. Reading fails if the zone is
     * unknown or the stored local time or offset is invalid under this JVM's zone rules.
     */
    private static final class CacheZonedDateTimeSerializer extends ImmutableSerializer<ZonedDateTime> {
        private final TimeSerializers.LocalDateTimeSerializer dateTimes = new TimeSerializers.LocalDateTimeSerializer();
        private final TimeSerializers.ZoneOffsetSerializer offsets = new TimeSerializers.ZoneOffsetSerializer();

        @Override
        public void write(final Kryo kryo, final Output output, final ZonedDateTime value) {
            dateTimes.write(kryo, output, value.toLocalDateTime());
            if (!value.equals(value.withEarlierOffsetAtOverlap())) {
                output.writeString(null);
                offsets.write(kryo, output, value.getOffset());
            }
            output.writeString(value.getZone().getId());
        }

        @Override
        public ZonedDateTime read(final Kryo kryo, final Input input, final Class<? extends ZonedDateTime> type) {
            final LocalDateTime dateTime = dateTimes.read(kryo, input, LocalDateTime.class);
            final String zoneId = input.readString();
            try {
                if (zoneId != null) {
                    // No offset was stored, so an overlap means the earlier one. A gap means the
                    // reader's zone rules differ from the writer's. of() would move the local time
                    // forward, and the instant is right only if the writer used the offset in force
                    // before the gap. The entry cannot confirm that, so reject it.
                    final ZoneId zone = ZoneId.of(zoneId);
                    return ZonedDateTime.ofStrict(dateTime, zone.getRules().getOffset(dateTime), zone);
                }
                final ZoneOffset offset = offsets.read(kryo, input, ZoneOffset.class);
                final String region = input.readString();
                if (region == null) {
                    throw new KryoException("Missing zone ID for an explicit ZonedDateTime offset");
                }
                return ZonedDateTime.ofStrict(dateTime, offset, ZoneId.of(region));
            } catch (final DateTimeException e) {
                throw new KryoException("Invalid zone or offset for cached ZonedDateTime " + dateTime, e);
            }
        }
    }
}
