package com.sayonora.warp.core;

import java.util.concurrent.atomic.AtomicInteger;

/** Counts the gRPC calls in progress, for the admin API. */
public final class ActiveCalls {

    private static final AtomicInteger active = new AtomicInteger(0);

    public static void acquire() {
        active.incrementAndGet();
    }

    public static void release() {
        active.updateAndGet(v -> Math.max(0, v - 1));
    }

    public static int activeCount() {
        return active.get();
    }

    private ActiveCalls() {
    }
}
