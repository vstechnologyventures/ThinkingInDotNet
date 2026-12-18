# Bounded asynchronous work queue (.NET 8)

This is a implementation of a bounded in-process work queue using `System.Threading.Channels`.

## Behaviour and contract

- The channel has a fixed capacity and uses `BoundedChannelFullMode.Wait`. Producers experience asynchronous backpressure when the buffer is full.
- Multiple workers process items concurrently. Completion order is **not** guaranteed to match enqueue order when more than one worker is used.
- `EnqueueAsync` registers an in-flight write before it leaves the queue's admission lock. `CompleteAsync` closes admission, waits for all registered writes to finish, completes the channel writer, and then waits for the worker to drain the queue.
- If a write is cancelled before the item is accepted, the item is not added to the queue. Once a write has completed successfully, subsequent cancellation does not remove the item.
- Exceptions thrown by a handler are passed to the optional asynchronous error callback. A handler failure does not stop the worker from processing subsequent items. If the error callback also throws, that exception is retained and reported by `CompleteAsync` after all workers have finished.
- `CompleteAsync` is idempotent, it can be called multiple times, including concurrently. All calls share the same completion task.
- `DisposeAsync` performs a graceful shutdown by completing the queue and waiting for the workers to finish. This also means disposal can wait indefinitely if a handler or error callback gets stuck.
- This is an in-memory queue, not a durable messaging system. Also, the configured capacity limits the number of items in the buffer; it does not limit the number of producer tasks waiting to enqueue work.

Callbacks should not synchronously wait for the queue to complete. In particular, calling `CompleteAsync` and blocking on it from inside a handler or error callback can cause a deadlock, since completion waits for the workers, including the one executing that callback.

## Build and test

The project target .NET 8 and requires the .NET 8 SDK. The included `global.json` pins the build to SDK 8.0.428 (with latest-patch roll-forward) to avoid selecting any previous or latter version(s) SDK for building the project.

```powershell
dotnet --version
# Expected: 8.0.428
dotnet restore .\BoundedAsyncWorkQueue.sln
dotnet build .\BoundedAsyncWorkQueue.sln --configuration Release --no-restore
dotnet test .\BoundedAsyncWorkQueue.sln --configuration Release --no-build
```

On macOS/Linux, use the same commands with `./BoundedAsyncWorkQueue.sln`.

The test suite also includes a deterministic enqueue/completion race test. It holds the worker, fills the bounded buffer, starts a blocked enqueue, begins completion, and verifies that completion waits for the in-flight write before draining all accepted items.

## Example

```csharp
await using var queue = new BoundedAsyncWorkQueue<int>(
    capacity: 100,
    workerCount: 4,
    handler: async (item) =>
    {
        await ProcessAsync(item);
    },
    onError: (item, exception) =>
    {
        logger.LogError(exception, "Failed to process {Item}", item);
        return ValueTask.CompletedTask;
    });

await queue.EnqueueAsync(42);

// Leaving the scope calls DisposeAsync and gracefully drains accepted work.
```

## Important operational considerations

A production host should impose its own shutdown deadline. This queue offers graceful draining only; it does not forcibly abort handlers. If a deadline expires, the host must decide what to do with the still-running process/work.
For durable delivery, retries, visibility timeouts, or cross-process coordination, use a broker or persistent job system rather than this queue.


## Validation record

Built and tested this locally using the .NET 8.0.428 SDK and runtime.

One detail worth mentioning is the global.json configuration. My development environment also had a .NET 10 preview SDK installed. Without the SDK pin, the CLI could select that SDK instead of the intended .NET 8 SDK. Pinning the version makes the build environment explicit and avoids that ambiguity.

The validation results were: 
- Restore: Successful
- Release build: succeeded
- Tests: 8 passed, 0 failed, 0 skipped

All eight tests passed on my local .NET 8 environment.