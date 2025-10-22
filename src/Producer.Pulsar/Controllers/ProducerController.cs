using Consumer.Pulsar.Application.Dtos.Requests;
using DotPulsar;
using DotPulsar.Abstractions;
using DotPulsar.Extensions;
using DotPulsar.Internal.PulsarApi;
using Microsoft.AspNetCore.Mvc;
using System.Text.Json;

namespace Producer.Pulsar.Controllers
{
    [ApiController]
    [Route("[controller]")]
    public class ProducerController : ControllerBase, IAsyncDisposable
    {
        
        private readonly ILogger<ProducerController> _logger;
        private readonly IPulsarClient _client;
        private IProducer<string> _producer;
        private string _topic;

        public ProducerController(ILogger<ProducerController> logger, IPulsarClient client, IServiceScopeFactory scopeFactory)
        {
            _logger = logger;
            _client = client;

            using var scope = scopeFactory.CreateScope();
            var configuration = scope.ServiceProvider.GetRequiredService<IConfiguration>();
            _topic = configuration["PULSAR_TOPIC"] ?? throw new InvalidOperationException("PULSAR_TOPIC not defined");

            _producer = _client.NewProducer(DotPulsar.Schema.String)
                                      .ProducerName("ProducerPulsar")
                                      .Topic(_topic)
                                      .Create();
        }

        [HttpPost]
        public async Task<IActionResult> ProduceMessage([FromBody] MessagePulsarRequest request)
        {
            try
            {
                var payload = JsonSerializer.Serialize(request, new JsonSerializerOptions
                {
                    PropertyNameCaseInsensitive = true
                });

                await _producer.Send(payload);

                _logger.LogInformation($"Produce message: {payload}");

                return Ok();
            }
            catch (Exception ex)
            {

                return BadRequest(ex);
            }
        }

        [NonAction]
        public async ValueTask DisposeAsync()
        {
            if (_producer != null)
            {
                await _producer.DisposeAsync();
            }
        }
    }
}
