#pragma once

#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "rpc/common/logger.hpp"
#include "rpc/protocol/message.hpp"
#include "rpc/transport/transport.hpp"

namespace rpc
{
    namespace server
    {
        enum class VType
        {
            BOOL = 0,
            INTEGRAL,
            NUMERIC,
            STRING,
            ARRAY,
            OBJECT,
            ANY
        };

        class MethodDescriptor
        {
        public:
            using ptr = std::shared_ptr<MethodDescriptor>;
            using ServiceCallback = std::function<void(const Json::Value &, Json::Value &)>;
            using ParamSpec = std::pair<std::string, VType>;

            MethodDescriptor(std::string &&method_name, std::vector<ParamSpec> &&params_spec,
                             VType return_type, ServiceCallback &&handler)
                : _method_name(std::move(method_name)),
                  _callback(std::move(handler)),
                  _params_spec(std::move(params_spec)),
                  _return_type(return_type) {}

            const std::string &method() const
            {
                return _method_name;
            }

            bool paramCheck(const Json::Value &params) const
            {
                for (const auto &spec : _params_spec)
                {
                    if (!params.isMember(spec.first))
                    {
                        ELOG("Missing required parameter: %s", spec.first.c_str());
                        return false;
                    }
                    if (!checkType(spec.second, params[spec.first]))
                    {
                        ELOG("Parameter type mismatch for: %s", spec.first.c_str());
                        return false;
                    }
                }
                return true;
            }

            bool invoke(const Json::Value &params, Json::Value &result) const
            {
                if (!_callback)
                {
                    ELOG("No callback registered for method: %s", _method_name.c_str());
                    return false;
                }
                try
                {
                    _callback(params, result);
                }
                catch (const std::exception &e)
                {
                    ELOG("Exception in RPC handler '%s': %s", _method_name.c_str(), e.what());
                    return false;
                }
                catch (...)
                {
                    ELOG("Unknown exception in RPC handler '%s'", _method_name.c_str());
                    return false;
                }
                if (!checkType(_return_type, result))
                {
                    ELOG("Return value type mismatch for method: %s", _method_name.c_str());
                    return false;
                }
                return true;
            }

        private:
            static bool checkType(VType vtype, const Json::Value &val)
            {
                switch (vtype)
                {
                case VType::BOOL:
                    return val.isBool();
                case VType::INTEGRAL:
                    return val.isIntegral();
                case VType::NUMERIC:
                    return val.isNumeric();
                case VType::STRING:
                    return val.isString();
                case VType::ARRAY:
                    return val.isArray();
                case VType::OBJECT:
                    return val.isObject();
                case VType::ANY:
                    return !val.isNull();
                }
                return false;
            }

        private:
            std::string _method_name;
            ServiceCallback _callback;
            std::vector<ParamSpec> _params_spec;
            VType _return_type;
        };

        class MethodBuilder
        {
        public:
            MethodBuilder &setMethodName(const std::string &name)
            {
                _method_name = name;
                return *this;
            }

            MethodBuilder &setReturnType(VType vtype)
            {
                _return_type = vtype;
                return *this;
            }

            MethodBuilder &addParam(const std::string &pname, VType vtype)
            {
                _params_spec.emplace_back(pname, vtype);
                return *this;
            }

            MethodBuilder &setCallback(const MethodDescriptor::ServiceCallback &cb)
            {
                _callback = cb;
                return *this;
            }

            MethodDescriptor::ptr build()
            {
                return std::make_shared<MethodDescriptor>(
                    std::move(_method_name), std::move(_params_spec), _return_type, std::move(_callback));
            }

        private:
            std::string _method_name;
            MethodDescriptor::ServiceCallback _callback;
            std::vector<MethodDescriptor::ParamSpec> _params_spec;
            VType _return_type = VType::OBJECT;
        };

        class ServiceManager
        {
        public:
            using ptr = std::shared_ptr<ServiceManager>;

            void insert(const MethodDescriptor::ptr &desc)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _services[desc->method()] = desc;
            }

            MethodDescriptor::ptr select(const std::string &method_name)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _services.find(method_name);
                if (it == _services.end())
                {
                    return MethodDescriptor::ptr();
                }
                return it->second;
            }

            void remove(const std::string &method_name)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _services.erase(method_name);
            }

        private:
            std::mutex _mutex;
            std::unordered_map<std::string, MethodDescriptor::ptr> _services;
        };

        class ServiceRouter
        {
        public:
            using ptr = std::shared_ptr<ServiceRouter>;

            ServiceRouter() : _service_manager(std::make_shared<ServiceManager>()) {}

            void onRpcRequest(const BaseConnection::ptr &conn, RpcRequest::ptr &request)
            {
                auto service = _service_manager->select(request->method());
                if (!service)
                {
                    ELOG("Method not found: %s", request->method().c_str());
                    sendResponse(conn, request, Json::Value(), RCode::RCODE_NOT_FOUND_SERVICE);
                    return;
                }
                if (!service->paramCheck(request->params()))
                {
                    ELOG("Parameter validation failed for method: %s", request->method().c_str());
                    sendResponse(conn, request, Json::Value(), RCode::RCODE_INVALID_PARAMS);
                    return;
                }
                Json::Value result;
                if (!service->invoke(request->params(), result))
                {
                    ELOG("Return type validation failed for method: %s", request->method().c_str());
                    sendResponse(conn, request, Json::Value(), RCode::RCODE_INTERNAL_ERROR);
                    return;
                }
                sendResponse(conn, request, result, RCode::RCODE_OK);
            }

            void registerMethod(const MethodDescriptor::ptr &service)
            {
                _service_manager->insert(service);
            }

            static void sendErrorResponse(const BaseConnection::ptr &conn, const RpcRequest::ptr &req, RCode rcode)
            {
                sendResponse(conn, req, Json::Value(), rcode);
            }

        private:
            static void sendResponse(const BaseConnection::ptr &conn, const RpcRequest::ptr &req,
                                     const Json::Value &res, RCode rcode)
            {
                auto msg = MessageFactory::create<RpcResponse>();
                msg->setId(req->rid());
                msg->setMType(MType::RSP_RPC);
                msg->setRCode(rcode);
                msg->setResult(res);
                if (!conn->send(msg) && rcode == RCode::RCODE_OK)
                {
                    ELOG("Failed to send RPC response for '%s' (possibly oversized > 1MB), sending fallback error!",
                         req->method().c_str());
                    auto err_msg = MessageFactory::create<RpcResponse>();
                    err_msg->setId(req->rid());
                    err_msg->setMType(MType::RSP_RPC);
                    err_msg->setRCode(RCode::RCODE_INTERNAL_ERROR);
                    err_msg->setResult(Json::Value());
                    conn->send(err_msg);
                }
            }

        private:
            ServiceManager::ptr _service_manager;
        };
    } // namespace server
} // namespace rpc
