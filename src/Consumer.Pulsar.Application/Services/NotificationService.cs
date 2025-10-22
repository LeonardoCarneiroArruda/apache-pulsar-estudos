using Consumer.Pulsar.Application.Dtos.Requests;
using Consumer.Pulsar.Application.Interfaces;
using DotPulsar.Abstractions;
using Microsoft.Extensions.Logging;

namespace Consumer.Pulsar.Application.Services
{
    public class NotificationService : INotificationService
    {
        private readonly ILogger<NotificationService> _logger;
        

        public NotificationService(ILogger<NotificationService> logger, IPulsarClient client)
        {
            _logger = logger;
           
        }

        public Task ConsumeMessageAsync(MessagePulsarRequest request, CancellationToken cancellationToken)
        {
            if (request.DLQ)
            {
                throw new Exception("Processing Dead Letter Queue message test");
            }

            _logger.LogInformation("Notification receive");
            _logger.LogInformation("Device: {1} - Message: {2}", request.Device, request.Message);
            return Task.CompletedTask;
        }
    }
}
