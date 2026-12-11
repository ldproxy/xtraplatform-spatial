/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.infra.db

import io.reactivex.rxjava3.core.Flowable
import io.reactivex.rxjava3.schedulers.TestScheduler
import spock.lang.Specification

import java.util.concurrent.TimeUnit

/**
 * A read is ended when it delivers no row for the window while rows are requested; time in which
 * no row is requested, e.g. while a sub-query waits with a full buffer for its turn, never counts.
 */
class ReadStallTimeoutSpec extends Specification {

    TestScheduler scheduler = new TestScheduler()

    Flowable<Integer> watched(Flowable<Integer> source) {
        ReadStallTimeout.apply(source, 10, TimeUnit.MINUTES, scheduler, { new IllegalStateException("stalled") })
    }

    def "a read that delivers no requested row for the window is ended"() {
        given:
        boolean cancelled = false
        def source = Flowable.<Integer> never().doOnCancel { cancelled = true }

        when:
        def subscriber = watched(source).test(1)
        scheduler.advanceTimeBy(9, TimeUnit.MINUTES)

        then:
        subscriber.assertNoErrors()

        when:
        scheduler.advanceTimeBy(2, TimeUnit.MINUTES)

        then:
        subscriber.assertError(IllegalStateException)
        cancelled
    }

    def "a read whose consumer requests no rows is not ended however long it waits"() {
        given:
        def source = Flowable.range(1, 5)

        when:
        def subscriber = watched(source).test(2)
        scheduler.advanceTimeBy(60, TimeUnit.MINUTES)

        then:
        subscriber.assertValues(1, 2)
        subscriber.assertNoErrors()
        subscriber.assertNotComplete()

        when:
        subscriber.request(3)

        then:
        subscriber.assertValues(1, 2, 3, 4, 5)
        subscriber.assertComplete()
    }

    def "the window starts with the request that makes rows due again"() {
        given:
        def source = Flowable.just(1, 2).concatWith(Flowable.<Integer> never())

        when:
        def subscriber = watched(source).test(2)
        scheduler.advanceTimeBy(30, TimeUnit.MINUTES)
        subscriber.request(1)
        scheduler.advanceTimeBy(9, TimeUnit.MINUTES)

        then:
        subscriber.assertValues(1, 2)
        subscriber.assertNoErrors()

        when:
        scheduler.advanceTimeBy(2, TimeUnit.MINUTES)

        then:
        subscriber.assertError(IllegalStateException)
    }

    def "a slow but progressing read is not ended however long it runs in total"() {
        given:
        def source = Flowable.interval(9, TimeUnit.MINUTES, scheduler).take(5).map { it.intValue() }

        when:
        def subscriber = watched(source).test()
        scheduler.advanceTimeBy(60, TimeUnit.MINUTES)

        then:
        subscriber.assertValues(0, 1, 2, 3, 4)
        subscriber.assertComplete()
        subscriber.assertNoErrors()
    }
}
