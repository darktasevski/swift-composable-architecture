@preconcurrency import Combine
import ComposableArchitecture
import Dispatch
import Testing

@MainActor
@Suite(.serialized)
struct TestStoreSettlementTests {
  @Test
  func foldsReceivedActionsThroughTheEndOfAnEffectChain() async throws {
    let store = NonExhaustiveTestStore(initialState: 0) {
      Reduce<Int, Int> { state, action in
        state += action
        return action < 3 ? .send(action + 1) : .none
      }
    }

    await store.send(1)

    let state = try await store.settledState()
    #expect(state == 6)
  }

  @Test
  func refusesAReadWhileAnEffectCanStillSendEvenAfterItWasSkipped() async throws {
    let (stream, continuation) = AsyncStream<Void>.makeStream()
    defer { continuation.finish() }
    let store = NonExhaustiveTestStore(initialState: 0) {
      Reduce<Int, Bool> { state, action in
        if action {
          return .run { send in
            for await _ in stream {
              await send(false)
            }
          }
        }
        state += 1
        return .none
      }
    }

    let effect = await store.send(true)

    await #expect(throws: TestStoreSettlementError.self) {
      try await store.settledState(timeout: .zero)
    }

    await Task {
      withUnsafeCurrentTask { $0?.cancel() }
      await #expect(throws: CancellationError.self) {
        try await store.settledState(timeout: .zero)
      }
    }.value

    await store.skipInFlightEffects()

    await #expect(throws: TestStoreSettlementError.self) {
      try await store.settledState(timeout: .zero)
    }

    continuation.yield()
    continuation.finish()
    await effect.finish()
    let state = try await store.settledState()
    #expect(state == 1)
  }

  @Test
  func refusesAReadBeforeAScheduledPublisherSubscribes() async throws {
    let scheduler = DispatchQueue.test
    let store = NonExhaustiveTestStore(initialState: 0) {
      Reduce<Int, Bool> { state, action in
        if action {
          return .publisher { Just(false).subscribe(on: scheduler) }
        }
        state += 1
        return .none
      }
    }

    await store.send(true)
    await #expect(throws: TestStoreSettlementError.self) {
      try await store.settledState(timeout: .zero)
    }

    await scheduler.advance()
    let state = try await store.settledState()
    #expect(state == 1)
  }

  @Test
  func refusesAReadWhenTheCallerIsCancelled() async {
    let store = NonExhaustiveTestStore(initialState: 0) {
      Reduce<Int, Bool> { _, _ in .none }
    }

    await Task {
      withUnsafeCurrentTask { $0?.cancel() }
      await #expect(throws: CancellationError.self) {
        try await store.settledState()
      }
    }.value
  }
}
