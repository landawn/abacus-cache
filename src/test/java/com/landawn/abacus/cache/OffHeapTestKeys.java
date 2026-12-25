/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Keys that control bin placement, lookup failures and thread handoff. */
final class OffHeapTestKeys {

    private OffHeapTestKeys() {
    }

    static final class ExceptionalHashKey {
        private final AtomicInteger hashCalls = new AtomicInteger();
        private volatile int exceptionalCall = Integer.MAX_VALUE;

        void throwOnHashCall(final int call) {
            hashCalls.set(0);
            exceptionalCall = call;
        }

        @Override
        public int hashCode() {
            if (hashCalls.incrementAndGet() == exceptionalCall) {
                exceptionalCall = Integer.MAX_VALUE;
                throw new IllegalStateException("forced hash failure");
            }

            return 17;
        }
    }

    /** Key whose {@code hashCode} can be armed to throw a given throwable (undeclared if checked) a set number of times. */
    static final class ThrowingHashKey {
        private final AtomicInteger remainingFailures = new AtomicInteger();
        private volatile Throwable failure;

        void throwOnNextHashCalls(final int count, final Throwable failure) {
            this.failure = failure;
            remainingFailures.set(count);
        }

        int remainingFailures() {
            return remainingFailures.get();
        }

        @Override
        public int hashCode() {
            if (remainingFailures.getAndUpdate(n -> n > 0 ? n - 1 : 0) > 0) {
                throw OffHeapTestSupport.<RuntimeException> sneakyThrow(failure);
            }

            return 31;
        }
    }

    /**
     * Key whose instances all share one hash (and thus one map bin) and are {@code Comparable}, so the
     * map compares them when it treeifies or searches that bin. After the allowed number of
     * comparisons, {@code compareTo} throws; alternatively, only one numbered comparison throws.
     *
     * <p>The tests using it depend on JDK 25 {@code ConcurrentHashMap} internals: a bin is treeified
     * at 8 nodes once the table has 64 bins, and a tree-bin lookup makes the same comparisons as the
     * search that precedes a compute's remapping function, while the tree insertion after it compares
     * again. If a later JDK changes that, their precondition assertions ("must eventually be
     * treeified", "must have been treeified") fail with an explicit message rather than passing vacuously.
     */
    static final class CollidingComparableKey implements Comparable<CollidingComparableKey> {
        final int id;
        private final AtomicInteger comparisons = new AtomicInteger();
        private volatile int allowedComparisons;
        private volatile int failingComparison;
        private volatile boolean failHashCode;
        private volatile int checkedFromComparison;

        CollidingComparableKey(final int id, final int allowedComparisons) {
            this.id = id;
            this.allowedComparisons = allowedComparisons;
        }

        int comparisons() {
            return comparisons.get();
        }

        /** Resets the comparison count and allows {@code count} further comparisons. */
        void allowComparisons(final int count) {
            comparisons.set(0);
            allowedComparisons = count;
            failingComparison = 0;
            checkedFromComparison = 0;
        }

        /** From the {@code number}-th comparison on (counted since the last reset), a failure is an undeclared checked exception. */
        void throwCheckedFrom(final int number) {
            checkedFromComparison = number;
        }

        /** Resets the comparison count and fails only the {@code number}-th comparison from now. */
        void failOnlyComparison(final int number) {
            allowComparisons(Integer.MAX_VALUE);
            failingComparison = number;
        }

        /** Makes {@code hashCode} throw, so any map lookup of this key fails before it compares. */
        void failHashCode(final boolean fail) {
            failHashCode = fail;
        }

        @Override
        public int compareTo(final CollidingComparableKey other) {
            final int number = comparisons.incrementAndGet();

            if (number > allowedComparisons || number == failingComparison) {
                if (checkedFromComparison > 0 && number >= checkedFromComparison) {
                    throw OffHeapTestSupport.<RuntimeException> sneakyThrow(new IOException("forced checked compareTo failure"));
                }

                throw new IllegalStateException("forced compareTo failure");
            }

            return Integer.compare(id, other.id);
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final CollidingComparableKey other && other.id == id;
        }

        @Override
        public int hashCode() {
            if (failHashCode) {
                throw new IllegalStateException("forced hashCode failure");
            }

            return 42;
        }
    }

    /**
     * A key with a fixed hash code, so the index iterates such keys in hash order, that can park the next
     * hash computed on any thread other than a given one (a removal hashes its key before locking it).
     */
    static final class HashedKey {
        final int hash;
        final CountDownLatch parked = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        private volatile Thread exempt;

        HashedKey(final int hash) {
            this.hash = hash;
        }

        void parkNextHashByAThreadOtherThan(final Thread thread) {
            exempt = thread;
        }

        @Override
        public int hashCode() {
            final Thread thread = exempt;

            if (thread != null && Thread.currentThread() != thread) {
                exempt = null;
                parked.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            return hash;
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final HashedKey other && other.hash == hash;
        }

        @Override
        public String toString() {
            return "HashedKey(" + hash + ")";
        }
    }
}
