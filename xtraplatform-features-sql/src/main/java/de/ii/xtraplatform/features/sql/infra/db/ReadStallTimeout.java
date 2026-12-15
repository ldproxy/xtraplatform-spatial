/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.infra.db;

import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Scheduler;
import io.reactivex.rxjava3.functions.Supplier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Ends a read that stopped delivering rows although rows were requested.
 *
 * <p>Only the time in which the consumer waits for a row counts. A read whose consumer requests no
 * rows is not stalled: a sub-query of a multi-query, for instance, reads ahead into a bounded
 * buffer and then waits, however long the sub-queries before it take, until its rows are due. The
 * window starts again with the request that makes rows due, and with every row delivered.
 */
final class ReadStallTimeout {

  // the stall is detected at most a tenth of the window late
  private static final long CHECKS_PER_WINDOW = 10;

  private ReadStallTimeout() {}

  static <T> Flowable<T> apply(
      Flowable<T> source,
      long timeout,
      TimeUnit unit,
      Scheduler scheduler,
      Supplier<? extends Throwable> error) {
    long windowMillis = unit.toMillis(timeout);
    long checkMillis = Math.max(1, windowMillis / CHECKS_PER_WINDOW);

    return Flowable.defer(
        () -> {
          Demand demand = new Demand(scheduler);
          AtomicBoolean stalled = new AtomicBoolean();
          Flowable<Long> stall =
              Flowable.interval(checkMillis, checkMillis, TimeUnit.MILLISECONDS, scheduler)
                  .filter(tick -> demand.waitsLongerThan(windowMillis))
                  .take(1)
                  .doOnNext(tick -> stalled.set(true));

          return source
              .doOnRequest(demand::requested)
              .doOnNext(row -> demand.delivered())
              .takeUntil(stall)
              .concatWith(
                  Flowable.defer(() -> stalled.get() ? Flowable.error(error) : Flowable.empty()));
        });
  }

  /** The rows requested but not yet delivered, and since when the consumer waits for them. */
  private static final class Demand {
    private final Scheduler scheduler;
    private final AtomicLong outstanding = new AtomicLong();
    private final AtomicLong waitingSince;

    Demand(Scheduler scheduler) {
      this.scheduler = scheduler;
      this.waitingSince = new AtomicLong(now());
    }

    void requested(long rows) {
      long before =
          outstanding.getAndUpdate(current -> current + rows < 0 ? Long.MAX_VALUE : current + rows);
      if (before == 0) {
        waitingSince.set(now());
      }
    }

    void delivered() {
      waitingSince.set(now());
      outstanding.getAndUpdate(
          current -> current == Long.MAX_VALUE ? current : Math.max(0, current - 1));
    }

    boolean waitsLongerThan(long windowMillis) {
      return outstanding.get() > 0 && now() - waitingSince.get() >= windowMillis;
    }

    private long now() {
      return scheduler.now(TimeUnit.MILLISECONDS);
    }
  }
}
