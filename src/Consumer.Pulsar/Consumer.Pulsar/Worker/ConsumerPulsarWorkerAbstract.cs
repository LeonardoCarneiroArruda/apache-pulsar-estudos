using DotPulsar;
using DotPulsar.Abstractions;
using DotPulsar.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Text;
using System.Text.Json;

namespace Consumer.Pulsar.Worker
{
    public abstract class ConsumerPulsarWorkerAbstract<T> : BackgroundService, IAsyncDisposable
    {
        private readonly ILogger<ConsumerPulsarWorkerAbstract<T>> _logger;
        private IConsumer<string>? _consumer;
        private IPulsarClient _pulsarClient;
        private ConsumerState consumerState;
        private int maxRetryProcessingMessage = 3;
        private IProducer<string> _producerDLQ;
        private IProducer<string> _producer;
        protected ConsumerPulsarWorkerAbstract(ILogger<ConsumerPulsarWorkerAbstract<T>> logger, IPulsarClient pulsarClient)
        {
            _logger = logger;
            _pulsarClient = pulsarClient;
        }
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var reconnectDelay = TimeSpan.FromSeconds(5);
            int attempt = 1; 

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    if (_consumer == null) 
                    {
                        _consumer = _pulsarClient.NewConsumer(Schema.String)
                                   .StateChangedHandler(Monitor)
                                   .SubscriptionName(GetType().Name)
                                   .SubscriptionType(SubscriptionType.Shared)
                                   .MessagePrefetchCount(1)
                                   .InitialPosition(SubscriptionInitialPosition.Earliest)
                                   .Topic(Topic)
                                   .Create();
                    }

                    if (_producerDLQ == null)
                    {
                        _producerDLQ = _pulsarClient.NewProducer(Schema.String)
                                     .ProducerName("ProducerPulsarDLQ")
                                     .Topic(TopicDLQ)
                                     .Create();
                    }

                    if (_producer == null)
                    {
                        _producer = _pulsarClient.NewProducer(Schema.String)
                                     .ProducerName("ProducerPulsarRetry")
                                     .Topic(Topic)
                                     .Create();
                    }

                    var state = await _consumer.OnStateChangeTo(ConsumerState.Active, TimeSpan.FromSeconds(5), stoppingToken);
                    consumerState = state;
                    _logger.LogInformation("{Worker} connected to Pulsar on topic {TopicName}", GetType().Name, Topic);

                    await Consumer(stoppingToken);

                }
                catch (OperationCanceledException)
                {
                    _logger.LogInformation("{Worker} is stopping due to cancellation", GetType().Name);
                    break;
                }
                catch (Exception e)
                {
                    _logger.LogError(e, "Connection attempt {Attempt} failed. Retrying in {Delay}...", attempt,
                    reconnectDelay);
                    await DisposeConsumerAsync();
                    attempt++;

                    await Task.Delay(reconnectDelay, stoppingToken);
                    
                }
            }

        }

        private async Task Consumer(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                if (_consumer == null)
                    throw new Exception("Consumer is not initialized");
                
                
                if (consumerState == ConsumerState.Closed || consumerState == ConsumerState.Disconnected || consumerState == ConsumerState.Faulted)
                    throw new Exception("Consumer is not connect Active. Exiting consumer loop.");

                _logger.LogInformation("Waiting for messages");
                var message = await _consumer.Receive(stoppingToken);

                try
                {
                    var payload = Encoding.UTF8.GetString(message.Data);
                    _logger.LogInformation("Received message: {Payload}", payload);

                    var data = JsonSerializer.Deserialize<T>(payload, new JsonSerializerOptions
                    {
                        PropertyNameCaseInsensitive = true
                    });

                    if (data != null)
                    {
                        var ack = await ProcessMessageAsync(data, stoppingToken);
                        if (ack)
                        {
                            await _consumer.Acknowledge(message, stoppingToken);
                            _logger.LogInformation("Message acknowledged: {MessageId}", message.MessageId);
                        }
                        else
                        {
                            throw new Exception("Failed to process message");
                        }
                    }
                    else
                    {
                        _logger.LogWarning("Invalid message format: {Payload}", payload);
                        await _consumer.Acknowledge(message, stoppingToken);
                    }
                }
                catch (Exception ex)
                {
                    string payload = Encoding.UTF8.GetString(message.Data);

                    _logger.LogError(ex, "Error processing message: {payload}", payload);
                    
                    message.Properties.TryGetValue("RetryCount", out string? retryCountValue);
                    
                    int retryCount = string.IsNullOrWhiteSpace(retryCountValue) ? 0 : int.Parse(retryCountValue);
                    retryCount++;

                    _logger.LogInformation("Current Retry Count: {RetryCount} | MessageId: {MessageId}", retryCount, message.MessageId);

                    if (retryCount >= maxRetryProcessingMessage)
                    {
                        _logger.LogWarning("Message reached max retry count. Sending to DLQ: {Payload}", payload);
                        await _producerDLQ.Send(payload);
                    }
                    else
                    {
                        await _producer.NewMessage().Property("RetryCount", retryCount.ToString()).Send(payload);
                    }
                    
                    await _consumer.Acknowledge(message, stoppingToken);
                }
            }
        }

        protected abstract string Topic { get; }
        protected abstract string TopicDLQ { get; }

        protected abstract Task<bool> ProcessMessageAsync(T request, CancellationToken cancellationToken);

        protected void Monitor(ConsumerStateChanged stateChanged)
        {
            consumerState = stateChanged.ConsumerState;
            _logger.LogInformation("The consumer topic '{Topic}' changed state to '{ConsumerState}'", stateChanged.Consumer.Topic, stateChanged.ConsumerState);

        }

        public async ValueTask DisposeAsync()
        {
            await DisposeConsumerAsync();
        }

        private async Task DisposeConsumerAsync()
        {
            try
            {
                if (_consumer != null)
                    await _consumer.DisposeAsync();
            }
            catch { }
            _consumer = null;
        }
    }

}
