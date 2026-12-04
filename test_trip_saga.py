import unittest

from trip_saga_lab import (
    BookingEvent,
    BookingStep,
    IdempotencyRegistry,
    NonRefundablePivotError,
    TripContext,
    TripEventBus,
    TripSagaOrchestrator,
    book_cab,
    book_concert_ticket,
    book_flight,
    book_hotel,
    build_choreographed_trip,
    cancel_cab,
    cancel_flight,
    cancel_hotel,
    cannot_refund_concert,
)


def default_steps() -> list[BookingStep]:
    return [
        BookingStep("book_flight", book_flight, cancel_flight),
        BookingStep("book_hotel", book_hotel, cancel_hotel),
        BookingStep("book_cab", book_cab, cancel_cab),
        BookingStep("book_concert", book_concert_ticket, cannot_refund_concert),
    ]


class CountingStep:
    """Wraps a forward action to count how many times it really executes."""

    def __init__(self, action):
        self.action = action
        self.calls = 0

    async def __call__(self, ctx):
        self.calls += 1
        return await self.action(ctx)


class TestOrchestration(unittest.IsolatedAsyncioTestCase):
    async def test_scenario_a_cab_failure_rolls_back_lifo(self):
        ctx = TripContext(fail_cab=True)
        orch = TripSagaOrchestrator(default_steps(), IdempotencyRegistry())
        await orch.execute(ctx)
        self.assertEqual(orch.status, "ROLLED_BACK")
        self.assertIsNone(ctx.flight_ref)
        self.assertIsNone(ctx.hotel_ref)
        self.assertIsNone(ctx.cab_ref)
        self.assertIsNone(ctx.concert_ref)
        self.assertEqual(ctx.failure_reason, "No cabs available at Goa airport")

    async def test_compensation_order_is_lifo(self):
        order: list[str] = []

        def track(name, action):
            async def wrapper(ctx):
                order.append(name)
                return await action(ctx)
            return wrapper

        steps = [
            BookingStep("book_flight", book_flight, track("cancel_flight", cancel_flight)),
            BookingStep("book_hotel", book_hotel, track("cancel_hotel", cancel_hotel)),
            BookingStep("book_cab", book_cab, track("cancel_cab", cancel_cab)),
        ]
        await TripSagaOrchestrator(steps, IdempotencyRegistry()).execute(TripContext(fail_cab=True))
        self.assertEqual(order, ["cancel_hotel", "cancel_flight"])

    async def test_scenario_c_happy_path_crosses_pivot(self):
        ctx = TripContext(fail_cab=False)
        orch = TripSagaOrchestrator(default_steps(), IdempotencyRegistry())
        await orch.execute(ctx)
        self.assertEqual(orch.status, "COMPLETED")
        prefix = ctx.trip_id[:6].upper()
        self.assertEqual(ctx.flight_ref, f"FLT-{prefix}")
        self.assertEqual(ctx.hotel_ref, f"HTL-{prefix}")
        self.assertEqual(ctx.cab_ref, f"CAB-{prefix}")
        self.assertEqual(ctx.concert_ref, f"VIP-{prefix}")


class TestChoreography(unittest.IsolatedAsyncioTestCase):
    async def test_scenario_b_cab_failure_emits_compensating_events(self):
        ctx = TripContext(fail_cab=True)
        bus = TripEventBus(IdempotencyRegistry())
        build_choreographed_trip(bus)
        await bus.publish(BookingEvent("TripRequested", ctx.correlation_id), ctx)
        self.assertEqual(
            bus.event_log,
            ["TripRequested", "FlightBooked", "HotelBooked",
             "CabBookingFailed", "HotelCancelled", "FlightCancelled"],
        )
        self.assertIsNone(ctx.flight_ref)
        self.assertIsNone(ctx.hotel_ref)
        self.assertIsNone(ctx.concert_ref)

    async def test_choreography_happy_path(self):
        ctx = TripContext(fail_cab=False)
        bus = TripEventBus(IdempotencyRegistry())
        build_choreographed_trip(bus)
        await bus.publish(BookingEvent("TripRequested", ctx.correlation_id), ctx)
        self.assertEqual(
            bus.event_log,
            ["TripRequested", "FlightBooked", "HotelBooked", "CabBooked", "ConcertBooked"],
        )
        self.assertIsNotNone(ctx.concert_ref)

    async def test_duplicate_event_is_ignored(self):
        ctx = TripContext(fail_cab=False)
        bus = TripEventBus(IdempotencyRegistry())
        build_choreographed_trip(bus)
        event = BookingEvent("TripRequested", ctx.correlation_id)
        await bus.publish(event, ctx)
        await bus.publish(event, ctx)
        self.assertEqual(bus.event_log.count("TripRequested"), 1)


class TestChallenges(unittest.IsolatedAsyncioTestCase):
    async def test_challenge_1_misplaced_pivot_is_unrecoverable(self):
        steps = default_steps()
        steps.insert(0, steps.pop())  # move book_concert to index 0
        ctx = TripContext(fail_cab=True)
        orch = TripSagaOrchestrator(steps, IdempotencyRegistry())
        with self.assertRaises(NonRefundablePivotError):
            await orch.execute(ctx)
        # Concert money is lost and the saga is stuck mid-compensation.
        self.assertIsNotNone(ctx.concert_ref)
        self.assertEqual(orch.status, "COMPENSATING")

    async def test_challenge_2_retry_is_idempotent(self):
        counters = {name: CountingStep(fn) for name, fn in [
            ("book_flight", book_flight), ("book_hotel", book_hotel),
            ("book_cab", book_cab), ("book_concert", book_concert_ticket)]}
        comps = [cancel_flight, cancel_hotel, cancel_cab, cannot_refund_concert]
        steps = [BookingStep(n, c, comp) for (n, c), comp in zip(counters.items(), comps)]

        ctx = TripContext(fail_cab=False)
        orch = TripSagaOrchestrator(steps, IdempotencyRegistry())
        await orch.execute(ctx)
        first_refs = (ctx.flight_ref, ctx.hotel_ref, ctx.cab_ref, ctx.concert_ref)
        await orch.execute(ctx)  # retry with same ctx + registry

        self.assertEqual(orch.status, "COMPLETED")
        self.assertEqual((ctx.flight_ref, ctx.hotel_ref, ctx.cab_ref, ctx.concert_ref), first_refs)
        for name, counter in counters.items():
            self.assertEqual(counter.calls, 1, f"{name} executed more than once")

    async def test_challenge_3_netpulse_mapping(self):
        steps = [
            BookingStep("register_node", book_flight, cancel_flight),
            BookingStep("assign_probe_slot", book_hotel, cancel_hotel),
            BookingStep("enable_alert_rule", book_cab, cancel_cab),
            BookingStep("page_oncall_sre", book_concert_ticket, cannot_refund_concert),
        ]
        registry = IdempotencyRegistry()
        ctx = TripContext(fail_cab=False)
        orch = TripSagaOrchestrator(steps, registry)
        await orch.execute(ctx)
        self.assertEqual(orch.status, "COMPLETED")
        for name in ["register_node", "assign_probe_slot", "enable_alert_rule", "page_oncall_sre"]:
            self.assertTrue(await registry.has_succeeded(f"{ctx.trip_id}:{name}:FORWARD"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
