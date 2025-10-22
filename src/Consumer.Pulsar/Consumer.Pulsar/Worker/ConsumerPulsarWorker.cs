using Consumer.Pulsar.Application.Dtos.Requests;
using Consumer.Pulsar.Application.Interfaces;
using DotPulsar.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Consumer.Pulsar.Worker
{
    public class ConsumerPulsarWorker : ConsumerPulsarWorkerAbstract<MessagePulsarRequest>
    {
        private string _topic;
        private string _topicDLQ;
        private readonly ILogger _logger;
        private INotificationService _notificationService;

        public ConsumerPulsarWorker(IServiceScopeFactory scopeFactory,
        ILogger<ConsumerPulsarWorkerAbstract<MessagePulsarRequest>> logger,
        IPulsarClient pulsarClient, INotificationService notificationService)
        : base(logger, pulsarClient)
        {
            _logger = logger;
            using var scope = scopeFactory.CreateScope();
            var configuration = scope.ServiceProvider.GetRequiredService<IConfiguration>();
            _topic = configuration["PULSAR_TOPIC"] ?? throw new InvalidOperationException("PULSAR_TOPIC not defined");
            _topicDLQ = configuration["PULSAR_TOPIC_DLQ"] ?? throw new InvalidOperationException("PULSAR_TOPIC_DLQ not defined");
            _notificationService = notificationService;
        }
        protected override string Topic { get { return _topic; } }
        protected override string TopicDLQ { get { return _topicDLQ; } }

        protected override async Task<bool> ProcessMessageAsync(MessagePulsarRequest request, CancellationToken cancellationToken)
        {
            try
            {
                await _notificationService.ConsumeMessageAsync(request, cancellationToken);
                return true;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to process annotation request");
                return false;
            }
        }
    }
}
