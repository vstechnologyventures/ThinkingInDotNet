using System.Collections.Concurrent;
using BoundedQueue;
using Xunit;

namespace BoundedQueue.Tests;

public sealed class BoundedAsyncWorkQueueTests
{
    [Fact]
    public async Task EnqueueAsync_AppliesBackpressure_WhenBufferAndWorkerAreBlocked()
    {
        var firstItemStarted = NewSignal();
        var releaseFirstItem = NewSignal();

        await using var queue = new BoundedAsyncWorkQueue< int >(
            capacity: 1,
            workerCount: 1,
            handler: async item =>
            {
                if( item == 1 )
                {
                    firstItemStarted.TrySetResult( true );
                    await releaseFirstItem.Task;
                }
            });

        await queue.EnqueueAsync( 1 );
        await firstItemStarted.Task.WaitAsync( TimeSpan.FromSeconds( 5 ) );
        await queue.EnqueueAsync( 2 ); // Occupies the one buffer slot.

        Task thirdWrite = queue.EnqueueAsync( 3 ).AsTask();
        Assert.False( thirdWrite.IsCompleted );

        releaseFirstItem.TrySetResult( true );
        await thirdWrite.WaitAsync( TimeSpan.FromSeconds( 5 ) );
        await queue.CompleteAsync();
    }

    [Fact]
    public async Task CompleteAsync_GracefullyDrainsAllAcceptedItems()
    {
        var processed = new ConcurrentBag< int >();

        var queue = new BoundedAsyncWorkQueue< int >(
            capacity: 8,
            workerCount: 3,
            handler: item =>
            {
                processed.Add( item );
                return ValueTask.CompletedTask;
            });

        for( int i = 0; i < 8; i++ )
        {
            await queue.EnqueueAsync( i );
        }

        await queue.CompleteAsync();

        Assert.Equal( 8, processed.Count );
        Assert.Equal( Enumerable.Range( 0, 8 ).OrderBy( value => value ), processed.OrderBy( value => value ) );
    }

    [Fact]
    public async Task CompleteAsync_IsIdempotent_AndRejectsNewEnqueues()
    {
        var release = NewSignal();
        var started = NewSignal();

        var queue = new BoundedAsyncWorkQueue< int >(
            capacity: 2,
            workerCount: 1,
            handler: async _ =>
            {
                started.TrySetResult( true );
                await release.Task;
            });

        await queue.EnqueueAsync( 1 );
        await started.Task.WaitAsync( TimeSpan.FromSeconds( 5 ) );

        Task firstCompletion = queue.CompleteAsync();
        Task secondCompletion = queue.CompleteAsync();

        Assert.Same( firstCompletion, secondCompletion );
        await Assert.ThrowsAsync< InvalidOperationException >(
            async () => await queue.EnqueueAsync( 2 ) );

        release.TrySetResult( true );
        await firstCompletion.WaitAsync( TimeSpan.FromSeconds( 5 ) );
        await queue.DisposeAsync();
    }

    [Fact]
    public async Task EnqueueAsync_CancellationCancelsBlockedWrite()
    {
        var started = NewSignal();
        var release = NewSignal();

        var queue = new BoundedAsyncWorkQueue< int >(
            capacity: 1,
            workerCount: 1,
            handler: async item =>
            {
                if( item == 1 )
                {
                    started.TrySetResult( true );
                    await release.Task;
                }
            });

        await queue.EnqueueAsync( 1 );
        await started.Task.WaitAsync( TimeSpan.FromSeconds( 5 ) );
        await queue.EnqueueAsync( 2 );

        using var cts = new CancellationTokenSource();
        Task blockedWrite = queue.EnqueueAsync( 3, cts.Token ).AsTask();
        cts.Cancel();

        await Assert.ThrowsAnyAsync< OperationCanceledException >(
            async () => await blockedWrite  );

        release.TrySetResult( true );
        await queue.CompleteAsync();
        await queue.DisposeAsync();
    }

    [Fact]
    public async Task HandlerFailure_IsReported_AndDoesNotStopOtherItems()
    {
        var processed = new ConcurrentBag< int >();
        var reported = new ConcurrentQueue<( int Item, Exception Error )>();

        var queue = new BoundedAsyncWorkQueue< int >(
            capacity: 4,
            workerCount: 1,
            handler: item =>
            {
                if( item == 1 )
                {
                    throw new InvalidOperationException( "processing failed" );
                }

                processed.Add( item );
                return ValueTask.CompletedTask;
            },
            onError: ( item, error ) =>
            {
                reported.Enqueue( ( item, error ) );
                return ValueTask.CompletedTask;
            });

        await queue.EnqueueAsync( 1 );
        await queue.EnqueueAsync( 2 );
        await queue.CompleteAsync();

        Assert.Contains( 2, processed );
        Assert.Single( reported );
        Assert.Equal( 1, reported.Single().Item );
        Assert.IsType< InvalidOperationException >( reported.Single().Error );
        await queue.DisposeAsync();
    }

    [Fact]
    public async Task ErrorCallbackFailure_IsReportedAfterWorkersDrain()
    {
        var processed = new ConcurrentBag< int >();

        var queue = new BoundedAsyncWorkQueue< int >(
            capacity: 4,
            workerCount: 1,
            handler: item =>
            {
                if( item == 1 )
                {
                    throw new InvalidOperationException( "handler failed" );
                }

                processed.Add(item);
                return ValueTask.CompletedTask;
            },
            onError: ( _, _ ) =>
                ValueTask.FromException( new ApplicationException( "logger failed" ) ) );

        await queue.EnqueueAsync( 1 );
        await queue.EnqueueAsync( 2 );

        AggregateException error =
            await Assert.ThrowsAsync< AggregateException >( () => queue.CompleteAsync() );

        Assert.Contains( error.InnerExceptions,
            ex => ex is ApplicationException &&
                  ex.Message == "logger failed" );
        Assert.Contains( 2, processed );

        // Completion is shared, including its faulted outcome.
        await Assert.ThrowsAsync<AggregateException>( () => queue.CompleteAsync() );
    }

    [Fact]
    public async Task CompleteAsync_WaitsForBlockedEnqueueAndDrainsAcceptedItems()
    {
        var firstItemStarted = NewSignal();
        var releaseFirstItem = NewSignal();
        var processed = new ConcurrentQueue< int >();

        var queue = new BoundedAsyncWorkQueue< int >(
            capacity: 1,
            workerCount: 1,
            handler: async item =>
            {
                processed.Enqueue( item );
                if( item == 1 )
                {
                    firstItemStarted.TrySetResult( true );
                    await releaseFirstItem.Task;
                }
            });

        try
        {
            await queue.EnqueueAsync( 1 );
            await firstItemStarted.Task.WaitAsync( TimeSpan.FromSeconds( 5 ) );
            await queue.EnqueueAsync( 2 );

            // Item 1 holds the worker and item 2 fills the only buffer slot.
            // EnqueueAsync executes synchronously to its first incomplete await,
            // so this task represents a registered write blocked by capacity.
            Task thirdWrite = queue.EnqueueAsync( 3 ).AsTask();
            Assert.False( thirdWrite.IsCompleted );

            Task completion = queue.CompleteAsync();
            Assert.False( completion.IsCompleted );

            releaseFirstItem.TrySetResult( true );
            await thirdWrite.WaitAsync( TimeSpan.FromSeconds( 5 ) );
            await completion.WaitAsync( TimeSpan.FromSeconds( 5 ) );

            Assert.Equal( new[] { 1, 2, 3 }, processed.ToArray() );
        }
        finally
        {
            releaseFirstItem.TrySetResult( true );
            await queue.CompleteAsync().WaitAsync( TimeSpan.FromSeconds( 5 ) );
        }
    }

    [Fact]
    public async Task ConcurrentEnqueueAndCompletion_DoesNotLoseSuccessfullyAcceptedItems()
    {
        const int producerCount = 8;
        const int itemsPerProducer = 100;

        var processed = new ConcurrentDictionary< int, byte >();
        var queue = new BoundedAsyncWorkQueue< int >(
            capacity: 16,
            workerCount: 4,
            handler: item =>
            {
                processed.TryAdd( item, 0 );
                return ValueTask.CompletedTask;
            });

        using var start = new ManualResetEventSlim( false );
        int acceptedCount = 0;

        Task[] producers = Enumerable.Range( 0, producerCount )
            .Select( producer => Task.Run( async () =>
            {
                start.Wait();
                for( int i = 0; i < itemsPerProducer; i++ )
                {
                    int item = producer * itemsPerProducer + i;
                    try
                    {
                        await queue.EnqueueAsync( item );
                        Interlocked.Increment( ref acceptedCount );
                    }
                    catch( InvalidOperationException )
                    {
                        // Completion won the admission race; this item was not accepted.
                        break;
                    }
                }
            }))
            .ToArray();

        start.Set();
        await queue.CompleteAsync();
        await Task.WhenAll( producers );

        Assert.Equal( acceptedCount, processed.Count );
        Assert.Equal( processed.Count, processed.Keys.Distinct().Count() );
    }

    private static TaskCompletionSource< bool > NewSignal() =>
        new( TaskCreationOptions.RunContinuationsAsynchronously );
}
