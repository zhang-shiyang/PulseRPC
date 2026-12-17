#pragma once

#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "rpc/common/logger.hpp"
#include "rpc/common/utils.hpp"
#include "rpc/protocol/message.hpp"
#include "rpc/transport/transport.hpp"

namespace rpc
{
    namespace server
    {
        class ProviderRegistry
        {
        public:
            using ptr = std::shared_ptr<ProviderRegistry>;

            struct Provider
            {
                using ptr = std::shared_ptr<Provider>;
                std::mutex _mutex;
                BaseConnection::ptr conn;
                Address host;
                std::unordered_set<std::string> methods;

                Provider(const BaseConnection::ptr &c, const Address &h) : conn(c), host(h) {}

                void appendMethod(const std::string &method)
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    methods.insert(method);
                }

                std::vector<std::string> snapshotMethods()
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    return std::vector<std::string>(methods.begin(), methods.end());
                }
            };

            void addProvider(const BaseConnection::ptr &c, const Address &h, const std::string &method)
            {
                Provider::ptr provider;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _conns.find(c);
                    if (it != _conns.end())
                    {
                        provider = it->second;
                    }
                    else
                    {
                        provider = std::make_shared<Provider>(c, h);
                        _conns[c] = provider;
                    }
                    _providers[method].insert(provider);
                }
                provider->appendMethod(method);
            }

            Provider::ptr getProvider(const BaseConnection::ptr &c)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _conns.find(c);
                if (it != _conns.end())
                {
                    return it->second;
                }
                return Provider::ptr();
            }

            void delProvider(const BaseConnection::ptr &c)
            {
                Provider::ptr provider;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _conns.find(c);
                    if (it == _conns.end())
                    {
                        return;
                    }
                    provider = it->second;
                    _conns.erase(it);
                }
                auto methods = provider->snapshotMethods();
                std::unique_lock<std::mutex> lock(_mutex);
                for (const auto &method : methods)
                {
                    auto mit = _providers.find(method);
                    if (mit != _providers.end())
                    {
                        mit->second.erase(provider);
                    }
                }
            }

            std::vector<Address> methodHosts(const std::string &method)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _providers.find(method);
                if (it == _providers.end())
                {
                    return {};
                }
                std::vector<Address> result;
                result.reserve(it->second.size());
                for (const auto &provider : it->second)
                {
                    result.push_back(provider->host);
                }
                return result;
            }

        private:
            std::mutex _mutex;
            std::unordered_map<std::string, std::set<Provider::ptr>> _providers;
            std::unordered_map<BaseConnection::ptr, Provider::ptr> _conns;
        };

        class DiscoveryRegistry
        {
        public:
            using ptr = std::shared_ptr<DiscoveryRegistry>;

            struct Discoverer
            {
                using ptr = std::shared_ptr<Discoverer>;
                std::mutex _mutex;
                BaseConnection::ptr conn;
                std::unordered_set<std::string> methods;

                explicit Discoverer(const BaseConnection::ptr &c) : conn(c) {}

                void appendMethod(const std::string &method)
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    methods.insert(method);
                }

                std::vector<std::string> snapshotMethods()
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    return std::vector<std::string>(methods.begin(), methods.end());
                }
            };

            Discoverer::ptr addDiscoverer(const BaseConnection::ptr &c, const std::string &method)
            {
                Discoverer::ptr discoverer;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _conns.find(c);
                    if (it != _conns.end())
                    {
                        discoverer = it->second;
                    }
                    else
                    {
                        discoverer = std::make_shared<Discoverer>(c);
                        _conns[c] = discoverer;
                    }
                    _discoverers[method].insert(discoverer);
                }
                discoverer->appendMethod(method);
                return discoverer;
            }

            void delDiscoverer(const BaseConnection::ptr &c)
            {
                Discoverer::ptr discoverer;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _conns.find(c);
                    if (it == _conns.end())
                    {
                        return;
                    }
                    discoverer = it->second;
                    _conns.erase(it);
                }
                auto methods = discoverer->snapshotMethods();
                std::unique_lock<std::mutex> lock(_mutex);
                for (const auto &method : methods)
                {
                    auto mit = _discoverers.find(method);
                    if (mit != _discoverers.end())
                    {
                        mit->second.erase(discoverer);
                    }
                }
            }

            void onlineNotify(const std::string &method, const Address &host)
            {
                notify(method, host, ServiceOptype::SERVICE_ONLINE);
            }

            void offlineNotify(const std::string &method, const Address &host)
            {
                notify(method, host, ServiceOptype::SERVICE_OFFLINE);
            }

        private:
            void notify(const std::string &method, const Address &host, ServiceOptype optype)
            {
                std::vector<BaseConnection::ptr> targets;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _discoverers.find(method);
                    if (it == _discoverers.end())
                    {
                        return;
                    }
                    targets.reserve(it->second.size());
                    for (const auto &discoverer : it->second)
                    {
                        targets.push_back(discoverer->conn);
                    }
                }

                auto msg_req = MessageFactory::create<ServiceRequest>();
                msg_req->setId(UuidGenerator::next());
                msg_req->setMType(MType::REQ_SERVICE);
                msg_req->setMethod(method);
                msg_req->setHost(host);
                msg_req->setOptype(optype);
                for (const auto &conn : targets)
                {
                    conn->send(msg_req);
                }
            }

        private:
            std::mutex _mutex;
            std::unordered_map<std::string, std::set<Discoverer::ptr>> _discoverers;
            std::unordered_map<BaseConnection::ptr, Discoverer::ptr> _conns;
        };

        class RegistryService
        {
        public:
            using ptr = std::shared_ptr<RegistryService>;

            RegistryService()
                : _providers(std::make_shared<ProviderRegistry>()),
                  _discoverers(std::make_shared<DiscoveryRegistry>()) {}

            void onServiceRequest(const BaseConnection::ptr &conn, const ServiceRequest::ptr &msg)
            {
                ServiceOptype optype = msg->optype();
                if (optype == ServiceOptype::SERVICE_REGISTRY)
                {
                    ILOG("Provider %s:%d registered method: %s",
                         msg->host().first.c_str(), msg->host().second, msg->method().c_str());
                    _providers->addProvider(conn, msg->host(), msg->method());
                    _discoverers->onlineNotify(msg->method(), msg->host());
                    sendRegistryResponse(conn, msg);
                }
                else if (optype == ServiceOptype::SERVICE_DISCOVER)
                {
                    ILOG("Client discovering method: %s", msg->method().c_str());
                    _discoverers->addDiscoverer(conn, msg->method());
                    sendDiscoverResponse(conn, msg);
                }
                else
                {
                    ELOG("Unsupported service optype: %d", static_cast<int>(optype));
                    sendErrorResponse(conn, msg);
                }
            }

            void onConnShutdown(const BaseConnection::ptr &conn)
            {
                auto provider = _providers->getProvider(conn);
                if (provider)
                {
                    ILOG("Provider %s:%d offline", provider->host.first.c_str(), provider->host.second);
                    auto methods = provider->snapshotMethods();
                    for (const auto &method : methods)
                    {
                        _discoverers->offlineNotify(method, provider->host);
                    }
                    _providers->delProvider(conn);
                }
                _discoverers->delDiscoverer(conn);
            }

        private:
            static void sendErrorResponse(const BaseConnection::ptr &conn, const ServiceRequest::ptr &msg)
            {
                auto msg_rsp = MessageFactory::create<ServiceResponse>();
                msg_rsp->setId(msg->rid());
                msg_rsp->setMType(MType::RSP_SERVICE);
                msg_rsp->setRCode(RCode::RCODE_INVALID_OPTYPE);
                msg_rsp->setOptype(ServiceOptype::SERVICE_UNKNOWN);
                conn->send(msg_rsp);
            }

            static void sendRegistryResponse(const BaseConnection::ptr &conn, const ServiceRequest::ptr &msg)
            {
                auto msg_rsp = MessageFactory::create<ServiceResponse>();
                msg_rsp->setId(msg->rid());
                msg_rsp->setMType(MType::RSP_SERVICE);
                msg_rsp->setRCode(RCode::RCODE_OK);
                msg_rsp->setOptype(ServiceOptype::SERVICE_REGISTRY);
                conn->send(msg_rsp);
            }

            void sendDiscoverResponse(const BaseConnection::ptr &conn, const ServiceRequest::ptr &msg)
            {
                auto msg_rsp = MessageFactory::create<ServiceResponse>();
                msg_rsp->setId(msg->rid());
                msg_rsp->setMType(MType::RSP_SERVICE);
                msg_rsp->setOptype(ServiceOptype::SERVICE_DISCOVER);
                std::vector<Address> hosts = _providers->methodHosts(msg->method());
                msg_rsp->setRCode(RCode::RCODE_OK);
                msg_rsp->setMethod(msg->method());
                msg_rsp->setHosts(hosts);
                conn->send(msg_rsp);
            }

        private:
            ProviderRegistry::ptr _providers;
            DiscoveryRegistry::ptr _discoverers;
        };
    } // namespace server
} // namespace rpc
