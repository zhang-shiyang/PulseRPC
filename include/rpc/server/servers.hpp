#pragma once

#include <functional>
#include <memory>

#include "rpc/client/clients.hpp"
#include "rpc/common/thread_pool.hpp"
#include "rpc/common/typed_rpc.hpp"
#include "rpc/protocol/dispatcher.hpp"
#include "rpc/server/registry_service.hpp"
#include "rpc/server/service_router.hpp"
#include "rpc/server/topic_broker.hpp"
#include "rpc/transport/default_transport.hpp"

namespace rpc
{
    namespace server
    {
        class RegistryServer
        {
        public:
            using ptr = std::shared_ptr<RegistryServer>;

            explicit RegistryServer(int port, int io_threads = 0)
                : _registry_service(std::make_shared<RegistryService>()),
                  _dispatcher(std::make_shared<Dispatcher>())
            {
                auto service_cb = std::bind(&RegistryService::onServiceRequest, _registry_service.get(),
                                            std::placeholders::_1, std::placeholders::_2);
                _dispatcher->registerHandler<ServiceRequest>(MType::REQ_SERVICE, service_cb);

                _server = ServerFactory::create(port, io_threads);
                auto message_cb = std::bind(&Dispatcher::onMessage, _dispatcher.get(),
                                            std::placeholders::_1, std::placeholders::_2);
                _server->setMessageCallback(message_cb);

                auto close_cb = std::bind(&RegistryServer::onConnShutdown, this, std::placeholders::_1);
                _server->setCloseCallback(close_cb);
            }

            void start()
            {
                _server->start();
            }

        private:
            void onConnShutdown(const BaseConnection::ptr &conn)
            {
                _registry_service->onConnShutdown(conn);
            }

        private:
            RegistryService::ptr _registry_service;
            Dispatcher::ptr _dispatcher;
            BaseServer::ptr _server;
        };

        class RpcServer
        {
        public:
            using ptr = std::shared_ptr<RpcServer>;

            RpcServer(const Address &access_addr, bool enable_registry = false,
                      const Address &registry_server_addr = Address(),
                      int io_threads = 0, int worker_threads = 0)
                : _enable_registry(enable_registry),
                  _access_addr(access_addr),
                  _router(std::make_shared<ServiceRouter>()),
                  _dispatcher(std::make_shared<Dispatcher>())
            {
                if (_enable_registry)
                {
                    _reg_client = std::make_shared<client::RegistryClient>(
                        registry_server_addr.first, registry_server_addr.second);
                }

                if (worker_threads > 0)
                {
                    _worker_pool = std::make_shared<ThreadPool>(static_cast<size_t>(worker_threads));
                }

                auto rpc_cb = std::bind(&RpcServer::onRpcRequest, this,
                                        std::placeholders::_1, std::placeholders::_2);
                _dispatcher->registerHandler<RpcRequest>(MType::REQ_RPC, rpc_cb);

                _dispatcher->registerHandler<HeartbeatRequest>(MType::REQ_HEARTBEAT,
                                                               &RpcServer::onHeartbeatRequest);

                _server = ServerFactory::create(access_addr.second, io_threads);
                auto message_cb = std::bind(&Dispatcher::onMessage, _dispatcher.get(),
                                            std::placeholders::_1, std::placeholders::_2);
                _server->setMessageCallback(message_cb);
            }

            void registerMethod(const MethodDescriptor::ptr &service)
            {
                if (_enable_registry)
                {
                    _reg_client->registerMethod(service->method(), _access_addr);
                }
                _router->registerMethod(service);
            }

            template <typename Func>
            void registerTypedMethod(const std::string &name, Func &&func)
            {
                registerMethod(makeTypedMethod(name, std::forward<Func>(func)));
            }

            void start()
            {
                _server->start();
            }

        private:
            static void onHeartbeatRequest(const BaseConnection::ptr &conn, HeartbeatRequest::ptr &req)
            {
                auto rsp = MessageFactory::create<HeartbeatResponse>();
                rsp->setId(req->rid());
                rsp->setMType(MType::RSP_HEARTBEAT);
                rsp->setRCode(RCode::RCODE_OK);
                rsp->setTimestamp(req->timestamp());
                conn->send(rsp);
            }

            void onRpcRequest(const BaseConnection::ptr &conn, RpcRequest::ptr &req)
            {
                if (_worker_pool)
                {
                    auto router = _router;
                    auto req_copy = req;
                    if (!_worker_pool->enqueue([router, conn, req_copy]() mutable {
                            router->onRpcRequest(conn, req_copy);
                        }))
                    {
                        ELOG("Worker pool rejected RPC '%s' (overloaded or stopping)!", req->method().c_str());
                        ServiceRouter::sendErrorResponse(conn, req, RCode::RCODE_INTERNAL_ERROR);
                    }
                    return;
                }
                _router->onRpcRequest(conn, req);
            }

        private:
            bool _enable_registry;
            Address _access_addr;
            client::RegistryClient::ptr _reg_client;
            ThreadPool::ptr _worker_pool;
            ServiceRouter::ptr _router;
            Dispatcher::ptr _dispatcher;
            BaseServer::ptr _server;
        };

        class TopicServer
        {
        public:
            using ptr = std::shared_ptr<TopicServer>;

            explicit TopicServer(int port, int io_threads = 0)
                : _broker(std::make_shared<TopicBroker>()),
                  _dispatcher(std::make_shared<Dispatcher>())
            {
                auto topic_cb = std::bind(&TopicBroker::onTopicRequest, _broker.get(),
                                          std::placeholders::_1, std::placeholders::_2);
                _dispatcher->registerHandler<TopicRequest>(MType::REQ_TOPIC, topic_cb);

                _server = ServerFactory::create(port, io_threads);
                auto message_cb = std::bind(&Dispatcher::onMessage, _dispatcher.get(),
                                            std::placeholders::_1, std::placeholders::_2);
                _server->setMessageCallback(message_cb);

                auto close_cb = std::bind(&TopicServer::onConnShutdown, this, std::placeholders::_1);
                _server->setCloseCallback(close_cb);
            }

            void start()
            {
                _server->start();
            }

        private:
            void onConnShutdown(const BaseConnection::ptr &conn)
            {
                _broker->onShutdown(conn);
            }

        private:
            TopicBroker::ptr _broker;
            Dispatcher::ptr _dispatcher;
            BaseServer::ptr _server;
        };
    } // namespace server
} // namespace rpc
