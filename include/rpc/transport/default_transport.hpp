#pragma once

#ifdef RPC_USE_PULSENET
#include "rpc/transport/pulsenet_transport.hpp"
namespace rpc
{
    using ServerFactory = PulseNetServerFactory;
    using ClientFactory = PulseNetClientFactory;
    inline const char *activeTransportName() { return "PulseNet"; }
} // namespace rpc
#else
#include "rpc/transport/muduo_transport.hpp"
namespace rpc
{
    using ServerFactory = MuduoServerFactory;
    using ClientFactory = MuduoClientFactory;
    inline const char *activeTransportName() { return "Muduo"; }
} // namespace rpc
#endif
