using Consumer.Pulsar.Application.Interfaces;
using Consumer.Pulsar.Application.Services;
using DotPulsar;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Consumer.Pulsar.IoC
{
    public static class DI
    {
        public static void AddServices(this IServiceCollection services, IConfiguration configuration)
        {
            services.AddSingleton(configuration);

            var pulsarUrl = configuration["PULSAR_SERVICE_URL"] ?? throw new Exception("PULSAR_SERVICE_URL variable not defined");
            var pulsarClient = PulsarClient.Builder().ServiceUrl(new Uri(pulsarUrl)).Build();
            services.AddSingleton(pulsarClient);

            services.AddScoped<INotificationService, NotificationService>();
        }
    }
}
