#pragma once

#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "rpc/client/call_manager.hpp"
#include "rpc/client/circuit_breaker.hpp"
#include "rpc/client/rpc_invoker.hpp"
#include "rpc/client/service_discovery.hpp"
#include "rpc/client/topic_subscriber.hpp"
#include "rpc/common/typed_rpc.hpp"
#include "rpc/protocol/dispatcher.hpp"
#include "rpc/transport/default_transport.hpp"

namespace rpc
{
    namespace client
    {
        class RegistryClient
        {
        public:
            using ptr = std::shared_ptr<RegistryClient>;

            RegistryClient(const std::string &ip, int port)
                : _call_manager(std::make_shared<CallManager>()),
                  _registrar(std::make_shared<ServiceRegistrar>(_call_manager)),
                  _dispatcher(std::make_shared<Dispatcher>())
            {
                auto rsp_cb = std::bind(&CallManager::onResponse, _call_manager.get(),
                                        std::placeholders::_1, std::placeholders::_2);
                _dispatcher->registerHandler<BaseMessage>(MType::RSP_SERVICE, rsp_cb);

                auto message_cb = std::bind(&Dispatcher::onMessage, _dispatcher.get(),
                                            std::placeholders::_1, std::placeholders::_2);
                auto close_cb = std::bind(&CallManager::onConnClosed, _call_manager.get(), std::placeholders::_1);
                _client = ClientFactory::create(ip, port);
                _client->setMessageCallback(message_cb);
                _client->setCloseCallback(close_cb);
                _client->connect();
            }

            bool registerMethod(const std::string &method, const Address &host)
            {
                return _registrar->registerMethod(_client->connection(), method, host);
            }

        private:
            CallManager::ptr _call_manager;
            ServiceRegistrar::ptr _registrar;
            Dispatcher::ptr _dispatcher;
            BaseClient::ptr _client;
        };

        class DiscoveryClient
        {
        public:
            using ptr = std::shared_ptr<DiscoveryClient>;

            DiscoveryClient(const std::string &ip, int port, const ServiceDiscovery::OfflineCallback &cb,
                            LoadBalanceStrategy strategy = LoadBalanceStrategy::ROUND_ROBIN)
                : _call_manager(std::make_shared<CallManager>()),
                  _discovery(std::make_shared<ServiceDiscovery>(_call_manager, cb, strategy)),
                  _dispatcher(std::make_shared<Dispatcher>())
            {
                auto rsp_cb = std::bind(&CallManager::onResponse, _call_manager.get(),
                                        std::placeholders::_1, std::placeholders::_2);
                _dispatcher->registerHandler<BaseMessage>(MType::RSP_SERVICE, rsp_cb);

                auto req_cb = std::bind(&ServiceDiscovery::onServiceNotification, _discovery.get(),
                                        std::placeholders::_1, std::placeholders::_2);
                _dispatcher->registerHandler<ServiceRequest>(MType::REQ_SERVICE, req_cb);

                auto message_cb = std::bind(&Dispatcher::onMessage, _dispatcher.get(),
                                            std::placeholders::_1, std::placeholders::_2);
                auto close_cb = std::bind(&CallManager::onConnClosed, _call_manager.get(), std::placeholders::_1);
                _client = ClientFactory::create(ip, port);
                _client->setMessageCallback(message_cb);
                _client->setCloseCallback(close_cb);
                _client->connect();
            }

            void setLoadBalanceStrategy(LoadBalanceStrategy strategy)
            {
                _discovery->setLoadBalanceStrategy(strategy);
            }

            bool discover(const std::string &method, Address &host, const std::string &hash_key = "")
            {
                return _discovery->discover(_client->connection(), method, host, hash_key);
            }

        private:
            CallManager::ptr _call_manager;
            ServiceDiscovery::ptr _discovery;
            Dispatcher::ptr _dispatcher;
            BaseClient::ptr _client;
        };

        class RpcClient
        {
        public:
            using ptr = std::shared_ptr<RpcClient>;

            RpcClient(bool enable_discovery, const std::string &ip, int port,
                      LoadBalanceStrategy strategy = LoadBalanceStrategy::ROUND_ROBIN)
                : _enable_discovery(enable_discovery),
                  _timeout_ms(CallManager::kDefaultTimeoutMs),
                  _max_retries(enable_discovery ? 2 : 0),
                  _call_manager(std::make_shared<CallManager>()),
                  _invoker(std::make_shared<RpcInvoker>(_call_manager)),
                  _dispatcher(std::make_shared<Dispatcher>())
            {
                auto rsp_cb = std::bind(&CallManager::onResponse, _call_manager.get(),
                                        std::placeholders::_1, std::placeholders::_2);
                _dispatcher->registerHandler<BaseMessage>(MType::RSP_RPC, rsp_cb);
                _dispatcher->registerHandler<BaseMessage>(MType::RSP_HEARTBEAT, rsp_cb);

                if (_enable_discovery)
                {
                    auto offline_cb = std::bind(&RpcClient::delClient, this, std::placeholders::_1);
                    _discovery_client = std::make_shared<DiscoveryClient>(ip, port, offline_cb, strategy);
                }
                else
                {
                    auto message_cb = std::bind(&Dispatcher::onMessage, _dispatcher.get(),
                                                std::placeholders::_1, std::placeholders::_2);
                    auto close_cb = std::bind(&CallManager::onConnClosed, _call_manager.get(), std::placeholders::_1);
                    _direct_client = ClientFactory::create(ip, port);
                    _direct_client->setMessageCallback(message_cb);
                    _direct_client->setCloseCallback(close_cb);
                    _direct_client->connect();
                }
            }

            ~RpcClient()
            {
                stopHeartbeat();
            }

            void setTimeout(int timeout_ms)
            {
                _timeout_ms = timeout_ms;
            }

            void setMaxRetries(int max_retries)
            {
                _max_retries = (max_retries < 0) ? 0 : max_retries;
            }

            void setCircuitBreakerConfig(const CircuitBreakerConfig &cfg)
            {
                _circuit_breaker.setConfig(cfg);
            }

            CircuitState circuitState(const std::string &node_key = "direct") const
            {
                return _circuit_breaker.state(node_key);
            }

            CircuitState circuitState(const Address &host) const
            {
                return _circuit_breaker.state(hostKey(host));
            }

            // Protocol-level RPC Heartbeat probe (direct mode)
            bool ping(int timeout_ms = 1000)
            {
                if (_enable_discovery || !_direct_client || !_direct_client->connected())
                {
                    return false;
                }
                return pingConnection(_direct_client->connection(), timeout_ms);
            }

            // Protocol-level RPC Heartbeat probe for a specific pooled provider host
            bool ping(const Address &host, int timeout_ms = 1000)
            {
                BaseClient::ptr client = getClient(host);
                if (!client || !client->connected())
                {
                    return false;
                }
                return pingConnection(client->connection(), timeout_ms);
            }

            // Background periodic heartbeat scanner to detect and evict half-open TCP zombie connections
            void startHeartbeat(int interval_ms = 5000, int timeout_ms = 1000)
            {
                if (interval_ms <= 0)
                {
                    return;
                }
                stopHeartbeat();
                {
                    std::lock_guard<std::mutex> lock(_hb_mutex);
                    _hb_stop = false;
                }
                _hb_thread = std::thread([this, interval_ms, timeout_ms]() {
                    while (true)
                    {
                        {
                            std::unique_lock<std::mutex> lock(_hb_mutex);
                            if (_hb_cv.wait_for(lock, std::chrono::milliseconds(interval_ms),
                                                [this]() { return _hb_stop; }))
                            {
                                return;
                            }
                        }
                        if (!_enable_discovery)
                        {
                            if (_direct_client && _direct_client->connected())
                            {
                                if (!pingConnection(_direct_client->connection(), timeout_ms))
                                {
                                    ELOG("Heartbeat failed on direct RPC connection, shutting down zombie socket");
                                    _circuit_breaker.recordFailure("direct");
                                    _direct_client->shutdown();
                                }
                            }
                        }
                        else
                        {
                            std::vector<std::pair<Address, BaseClient::ptr>> snapshot;
                            {
                                std::unique_lock<std::mutex> lock(_mutex);
                                snapshot.reserve(_rpc_clients.size());
                                for (const auto &kv : _rpc_clients)
                                {
                                    snapshot.push_back(kv);
                                }
                            }
                            for (const auto &kv : snapshot)
                            {
                                if (!kv.second || !kv.second->connected())
                                {
                                    continue;
                                }
                                if (!pingConnection(kv.second->connection(), timeout_ms))
                                {
                                    ELOG("Heartbeat failed for provider %s:%d, evicting connection",
                                         kv.first.first.c_str(), kv.first.second);
                                    _circuit_breaker.recordFailure(hostKey(kv.first));
                                    kv.second->shutdown();
                                    delClient(kv.first);
                                }
                            }
                        }
                    }
                });
            }

            void stopHeartbeat()
            {
                {
                    std::lock_guard<std::mutex> lock(_hb_mutex);
                    _hb_stop = true;
                }
                _hb_cv.notify_all();
                if (_hb_thread.joinable())
                {
                    _hb_thread.join();
                }
            }

            void setLoadBalanceStrategy(LoadBalanceStrategy strategy)
            {
                if (_discovery_client)
                {
                    _discovery_client->setLoadBalanceStrategy(strategy);
                }
            }

            size_t pendingCallCount() const
            {
                return _call_manager->pendingCount();
            }

            bool call(const std::string &method, const Json::Value &params, Json::Value &result,
                      const std::string &hash_key = "")
            {
                int attempts = 1 + _max_retries;
                for (int i = 0; i < attempts; ++i)
                {
                    Address selected_host;
                    std::string node_key = "direct";
                    BaseClient::ptr client;

                    if (_enable_discovery)
                    {
                        if (!_discovery_client->discover(method, selected_host, hash_key))
                        {
                            ELOG("No provider found for method: %s", method.c_str());
                            return false;
                        }
                        node_key = hostKey(selected_host);
                        if (!_circuit_breaker.allowRequest(node_key))
                        {
                            ILOG("Circuit breaker OPEN for %s, fast-failing RPC '%s' (attempt %d/%d)",
                                 node_key.c_str(), method.c_str(), i + 1, attempts);
                            if (i + 1 < attempts)
                            {
                                continue;
                            }
                            return false;
                        }
                        client = getOrConnectClient(selected_host);
                    }
                    else
                    {
                        if (!_circuit_breaker.allowRequest(node_key))
                        {
                            ILOG("Circuit breaker OPEN for direct RPC '%s', fast-failing", method.c_str());
                            return false;
                        }
                        client = _direct_client;
                    }

                    if (!client || !client->connected())
                    {
                        _circuit_breaker.recordFailure(node_key);
                        if (_enable_discovery && !selected_host.first.empty())
                        {
                            delClient(selected_host);
                        }
                        if (i + 1 < attempts)
                        {
                            ILOG("Retrying RPC '%s' (attempt %d/%d) after connection failure",
                                 method.c_str(), i + 2, attempts);
                            continue;
                        }
                        return false;
                    }

                    RCode err_code = RCode::RCODE_OK;
                    if (_invoker->call(client->connection(), method, params, result, _timeout_ms, &err_code))
                    {
                        _circuit_breaker.recordSuccess(node_key);
                        return true;
                    }

                    bool retryable = (err_code == RCode::RCODE_DISCONNECTED || err_code == RCode::RCODE_TIMEOUT);
                    if (retryable || err_code == RCode::RCODE_INTERNAL_ERROR)
                    {
                        _circuit_breaker.recordFailure(node_key);
                    }
                    if (!retryable || i + 1 >= attempts)
                    {
                        return false;
                    }
                    ILOG("Retrying RPC '%s' (attempt %d/%d) due to: %s",
                         method.c_str(), i + 2, attempts, errReason(err_code).c_str());
                }
                return false;
            }

            bool call(const std::string &method, const Json::Value &params, RpcInvoker::JsonAsyncResponse &result,
                      const std::string &hash_key = "")
            {
                BaseClient::ptr client = getClient(method, hash_key, nullptr);
                if (!client || !client->connected())
                {
                    return false;
                }
                return _invoker->call(client->connection(), method, params, result, _timeout_ms);
            }

            bool call(const std::string &method, const Json::Value &params, const RpcInvoker::JsonResponseCallback &cb,
                      const std::string &hash_key = "")
            {
                BaseClient::ptr client = getClient(method, hash_key, nullptr);
                if (!client || !client->connected())
                {
                    return false;
                }
                return _invoker->call(client->connection(), method, params, cb, _timeout_ms);
            }

            template <typename R, typename... Args>
            bool callTyped(const std::string &method, R &out_result, Args &&...args)
            {
                Json::Value params = packTypedParams(std::forward<Args>(args)...);
                Json::Value raw_result;
                if (!call(method, params, raw_result))
                {
                    return false;
                }
                return JsonCodec<R>::fromJson(raw_result, out_result);
            }

            template <typename... Args>
            bool callTypedVoid(const std::string &method, Args &&...args)
            {
                Json::Value params = packTypedParams(std::forward<Args>(args)...);
                Json::Value raw_result;
                return call(method, params, raw_result);
            }

        private:
            static std::string hostKey(const Address &host)
            {
                return host.first + ":" + std::to_string(host.second);
            }

            bool pingConnection(const BaseConnection::ptr &conn, int timeout_ms)
            {
                if (!conn || !conn->connected())
                {
                    return false;
                }
                auto req = MessageFactory::create<HeartbeatRequest>();
                req->setId(UuidGenerator::next());
                req->setMType(MType::REQ_HEARTBEAT);
                int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::system_clock::now().time_since_epoch())
                                     .count();
                req->setTimestamp(now_ms);

                BaseMessage::ptr rsp;
                if (!_call_manager->send(conn, req, rsp, timeout_ms))
                {
                    return false;
                }
                auto hb_rsp = std::dynamic_pointer_cast<HeartbeatResponse>(rsp);
                return (hb_rsp && hb_rsp->rcode() == RCode::RCODE_OK);
            }

            BaseClient::ptr getOrConnectClient(const Address &host)
            {
                BaseClient::ptr client = getClient(host);
                if (client && client->connected())
                {
                    return client;
                }
                std::unique_lock<std::mutex> conn_lock(_connect_mutex);
                client = getClient(host);
                if (!client || !client->connected())
                {
                    client = newClient(host);
                }
                return client;
            }

            BaseClient::ptr newClient(const Address &host)
            {
                auto message_cb = std::bind(&Dispatcher::onMessage, _dispatcher.get(),
                                            std::placeholders::_1, std::placeholders::_2);
                auto call_mgr = _call_manager;
                auto client = ClientFactory::create(host.first, host.second, _timeout_ms);
                client->setMessageCallback(message_cb);
                // Only wake pending calls here; do NOT erase client from _rpc_clients inside its own
                // EventLoopThread, or ~MuduoClient() -> ~EventLoopThread() would self-join / race.
                client->setCloseCallback([call_mgr](const BaseConnection::ptr &conn) {
                    call_mgr->onConnClosed(conn);
                });
                client->connect();
                if (!client->connected())
                {
                    ELOG("Failed to connect to provider %s:%d", host.first.c_str(), host.second);
                    return BaseClient::ptr();
                }
                putClient(host, client);
                return client;
            }

            BaseClient::ptr getClient(const Address &host)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _rpc_clients.find(host);
                if (it == _rpc_clients.end())
                {
                    return BaseClient::ptr();
                }
                return it->second;
            }

            BaseClient::ptr getClient(const std::string &method, const std::string &hash_key, Address *out_host)
            {
                if (_enable_discovery)
                {
                    Address host;
                    if (!_discovery_client->discover(method, host, hash_key))
                    {
                        ELOG("No provider found for method: %s", method.c_str());
                        return BaseClient::ptr();
                    }
                    if (out_host)
                    {
                        *out_host = host;
                    }
                    BaseClient::ptr client = getClient(host);
                    if (client && client->connected())
                    {
                        return client;
                    }
                    std::unique_lock<std::mutex> conn_lock(_connect_mutex);
                    client = getClient(host);
                    if (!client || !client->connected())
                    {
                        client = newClient(host);
                    }
                    return client;
                }
                return _direct_client;
            }

            void putClient(const Address &host, const BaseClient::ptr &client)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _rpc_clients[host] = client;
            }

            void delClient(const Address &host)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _rpc_clients.erase(host);
            }

        private:
            struct AddressHash
            {
                size_t operator()(const Address &host) const
                {
                    return std::hash<std::string>{}(host.first + ":" + std::to_string(host.second));
                }
            };

            bool _enable_discovery;
            int _timeout_ms;
            int _max_retries;
            CircuitBreakerRegistry _circuit_breaker;
            DiscoveryClient::ptr _discovery_client;
            CallManager::ptr _call_manager;
            RpcInvoker::ptr _invoker;
            Dispatcher::ptr _dispatcher;
            BaseClient::ptr _direct_client;
            std::mutex _connect_mutex;
            std::mutex _mutex;
            std::unordered_map<Address, BaseClient::ptr, AddressHash> _rpc_clients;
            std::mutex _hb_mutex;
            std::condition_variable _hb_cv;
            bool _hb_stop = true;
            std::thread _hb_thread;
        };

        class TopicClient
        {
        public:
            using ptr = std::shared_ptr<TopicClient>;

            TopicClient(const std::string &ip, int port)
                : _call_manager(std::make_shared<CallManager>()),
                  _subscriber(std::make_shared<TopicSubscriber>(_call_manager)),
                  _dispatcher(std::make_shared<Dispatcher>())
            {
                auto rsp_cb = std::bind(&CallManager::onResponse, _call_manager.get(),
                                        std::placeholders::_1, std::placeholders::_2);
                _dispatcher->registerHandler<BaseMessage>(MType::RSP_TOPIC, rsp_cb);

                auto msg_cb = std::bind(&TopicSubscriber::onPublish, _subscriber.get(),
                                        std::placeholders::_1, std::placeholders::_2);
                _dispatcher->registerHandler<TopicRequest>(MType::REQ_TOPIC, msg_cb);

                auto message_cb = std::bind(&Dispatcher::onMessage, _dispatcher.get(),
                                            std::placeholders::_1, std::placeholders::_2);
                auto close_cb = std::bind(&CallManager::onConnClosed, _call_manager.get(), std::placeholders::_1);
                _broker_client = ClientFactory::create(ip, port);
                _broker_client->setMessageCallback(message_cb);
                _broker_client->setCloseCallback(close_cb);
                _broker_client->connect();
            }

            bool create(const std::string &key)
            {
                return _subscriber->create(_broker_client->connection(), key);
            }

            bool remove(const std::string &key)
            {
                return _subscriber->remove(_broker_client->connection(), key);
            }

            bool subscribe(const std::string &key, const TopicSubscriber::SubCallback &cb)
            {
                return _subscriber->subscribe(_broker_client->connection(), key, cb);
            }

            bool cancel(const std::string &key)
            {
                return _subscriber->cancel(_broker_client->connection(), key);
            }

            bool publish(const std::string &key, const std::string &msg)
            {
                return _subscriber->publish(_broker_client->connection(), key, msg);
            }

            void shutdown()
            {
                _broker_client->shutdown();
            }

        private:
            CallManager::ptr _call_manager;
            TopicSubscriber::ptr _subscriber;
            Dispatcher::ptr _dispatcher;
            BaseClient::ptr _broker_client;
        };
    } // namespace client
} // namespace rpc
