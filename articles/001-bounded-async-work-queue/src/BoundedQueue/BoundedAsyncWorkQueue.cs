using System.Collections.Concurrent;
using System.Threading.Channels;

namespace BoundedQueue;

/// <summary>
/// A bounded, in-process asynchronous work queue with graceful completion.
/// Accepted items are drained before CompleteAsync finishes.
/// </summary>
public sealed class BoundedAsyncWorkQueue<T> : IAsyncDisposable
{
    private readonly object _admissionGate = new();
    private readonly Channel<T> _channel;
    private readonly Func<T, ValueTask> _handler;
    private readonly Func<T, Exception, ValueTask> _onError;
    private readonly Task[] _workers;
    private readonly ConcurrentQueue<Exception> _errorCallbackFailures = new();

    private bool _accepting = true;
    private int _activeEnqueues;
    private TaskCompletionSource<bool> _enqueuesDrained = CompletedSignal();
    private Task? _completionTask;

    public BoundedAsyncWorkQueue(
        int capacity,
        int workerCount,
        Func<T, ValueTask> handler,
        Func<T, Exception, ValueTask>? onError = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(workerCount);

        _handler = handler ?? throw new ArgumentNullException(nameof(handler));
        _onError = onError ?? ((_, _) => ValueTask.CompletedTask);

        _channel = Channel.CreateBounded<T>(new BoundedChannelOptions(capacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = workerCount == 1,
            SingleWriter = false,
            AllowSynchronousContinuations = false
        });

        _workers = Enumerable.Range(0, workerCount)
            .Select(_ => ProcessItemsAsync())
            .ToArray();
    }

    /// <summary>
    /// Enqueues an item, waiting asynchronously when the bounded buffer is full.
    /// Cancellation applies to this write only; it does not cancel accepted work.
    /// </summary>
    public async ValueTask EnqueueAsync(
        T item,
        CancellationToken cancellationToken = default)
    {
        lock (_admissionGate)
        {
            if (!_accepting)
            {
                throw new InvalidOperationException(
                    "The queue is completing and no longer accepts new items.");
            }

            if (_activeEnqueues == 0)
            {
                _enqueuesDrained = new TaskCompletionSource< bool >( TaskCreationOptions.RunContinuationsAsynchronously );
            }

            _activeEnqueues++;
        }

        try
        {
            await _channel.Writer
                .WriteAsync( item, cancellationToken )
                .ConfigureAwait( false );
        }
        finally
        {
            lock( _admissionGate )
            {
                _activeEnqueues--;
                if( _activeEnqueues == 0 )
                {
                    _enqueuesDrained.TrySetResult( true );
                }
            }
        }
    }

    /// <summary>
    /// Stops admission, waits for in-flight writes, closes the writer, and
    /// waits for every accepted item to be processed.
    /// </summary>
    public Task CompleteAsync()
    {
        lock( _admissionGate )
        {
            if( _completionTask is not null )
            {
                return _completionTask;
            }

            _accepting = false;
            Task pendingEnqueues = _enqueuesDrained.Task;
            _completionTask = CompleteCoreAsync( pendingEnqueues );
            return _completionTask;
        }
    }

    public async ValueTask DisposeAsync()
    {
        await CompleteAsync().ConfigureAwait( false );
    }

    private async Task CompleteCoreAsync( Task pendingEnqueues )
    {
        await pendingEnqueues.ConfigureAwait( false );

        // Admission is closed and all registered writes have finished.
        _channel.Writer.TryComplete();

        await Task.WhenAll( _workers ).ConfigureAwait( false );

        if( !_errorCallbackFailures.IsEmpty )
        {
            throw new AggregateException(
                "One or more error callbacks failed.",
                _errorCallbackFailures);
        }
    }

    private async Task ProcessItemsAsync()
    {
        await foreach( T item in _channel.Reader.ReadAllAsync().ConfigureAwait( false ) )
        {
            try
            {
                await _handler( item ).ConfigureAwait( false );
            }
            catch( Exception handlerException )
            {
                try
                {
                    await _onError(item, handlerException).ConfigureAwait( false );
                }
                catch( Exception callbackException )
                {
                    _errorCallbackFailures.Enqueue( callbackException );
                }
            }
        }
    }

    private static TaskCompletionSource< bool > CompletedSignal()
    {
        var signal = new TaskCompletionSource<bool>( TaskCreationOptions.RunContinuationsAsynchronously );
        signal.SetResult( true );
        return signal;
    }
}
