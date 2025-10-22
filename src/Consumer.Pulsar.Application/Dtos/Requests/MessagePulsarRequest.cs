using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Consumer.Pulsar.Application.Dtos.Requests
{
    public record MessagePulsarRequest
    {
        public string Device { get; set; }

        public string Message { get; set; }

        public bool DLQ { get; set; }
    }
}
