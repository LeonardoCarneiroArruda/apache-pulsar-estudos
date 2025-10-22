using Consumer.Pulsar.IoC;
using Consumer.Pulsar.Worker;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.Configure<HostOptions>(options =>
{
    options.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.Ignore;
});

DI.AddServices(builder.Services, builder.Configuration);

builder.Services.AddHostedService<ConsumerPulsarWorker>();

var host = builder.Build();

host.Run();