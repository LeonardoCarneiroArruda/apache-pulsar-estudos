using Consumer.Pulsar.Application.Dtos.Requests;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Consumer.Pulsar.Application.Interfaces
{
    public interface INotificationService
    {
        Task ConsumeMessageAsync(MessagePulsarRequest request, CancellationToken cancellationToken);
    }
}
