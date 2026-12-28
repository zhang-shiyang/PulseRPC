#pragma once

#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "rpc/common/logger.hpp"
#include "rpc/protocol/message.hpp"
#include "rpc/transport/transport.hpp"

namespace rpc
{
    namespace client
    {
        class CallManager
        {
        public:
            using ptr = std::shared_ptr<CallManager>;
            using ResponseCallback = std::function<void(const BaseMessage::ptr &)>;
            using AsyncResponse = std::future<BaseMessage::ptr>;
            using Clock = std::chrono::steady_clock;

            static constexpr int kDefaultTimeoutMs = 3000;

            struct PendingCall
            {
                using ptr = std::shared_ptr<PendingCall>;
                BaseConnection::ptr conn;
                BaseMessage::ptr request;
                RType rtype = RType::REQ_ASYNC;
                std::promise<BaseMessage::ptr> promise;
                ResponseCallback callback;
                bool has_deadline = false;
                Clock::time_point deadline;
            };

            CallManager() : _stopping(false), _timeout_thread(&CallManager::timeoutLoop, this) {}

            ~CallManager()
            {
                stop();
            }

            CallManager(const CallManager &) = delete;
            CallManager &operator=(const CallManager &) = delete;

            void stop()
            {
                std::vector<PendingCall::ptr> remaining;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    if (_stopping)
                    {
                        return;
                    }
                    _stopping = true;
                    remaining.reserve(_pending_calls.size());
                    for (auto &kv : _pending_calls)
                    {
                        remaining.push_back(kv.second);
                    }
                    _pending_calls.clear();
                }
                _cv.notify_all();
                if (_timeout_thread.joinable())
                {
                    _timeout_thread.join();
                }
                for (auto &call : remaining)
                {
                    completeCall(call, makeErrorResponse(call->request, RCode::RCODE_DISCONNECTED));
                }
            }

            void onResponse(const BaseConnection::ptr &conn, BaseMessage::ptr &msg)
            {
                (void)conn;
                std::string rid = msg->rid();
                PendingCall::ptr call = takePending(rid);
                if (!call)
                {
                    DLOG("Received late or unknown response for rid: %s", rid.c_str());
                    return;
                }
                completeCall(call, msg);
            }

            void onConnClosed(const BaseConnection::ptr &conn)
            {
                if (!conn)
                {
                    return;
                }
                std::vector<PendingCall::ptr> affected;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    for (auto it = _pending_calls.begin(); it != _pending_calls.end();)
                    {
                        if (it->second->conn == conn)
                        {
                            affected.push_back(it->second);
                            it = _pending_calls.erase(it);
                        }
                        else
                        {
                            ++it;
                        }
                    }
                }
                for (auto &call : affected)
                {
                    ELOG("Connection closed while waiting for rid: %s", call->request->rid().c_str());
                    completeCall(call, makeErrorResponse(call->request, RCode::RCODE_DISCONNECTED));
                }
            }

            bool send(const BaseConnection::ptr &conn, const BaseMessage::ptr &req,
                      AsyncResponse &async_rsp, int timeout_ms = kDefaultTimeoutMs)
            {
                if (!conn || !conn->connected())
                {
                    ELOG("Send failed: connection is not active!");
                    return false;
                }
                PendingCall::ptr call = addPending(conn, req, RType::REQ_ASYNC, ResponseCallback(), timeout_ms);
                if (!call)
                {
                    ELOG("Failed to register pending call!");
                    return false;
                }
                if (!conn->connected())
                {
                    takePending(req->rid());
                    ELOG("Send aborted: connection closed during registration!");
                    return false;
                }
                async_rsp = call->promise.get_future();
                if (!conn->send(req))
                {
                    takePending(req->rid());
                    ELOG("Send failed (oversized frame or closed connection) for rid: %s", req->rid().c_str());
                    return false;
                }
                return true;
            }

            bool send(const BaseConnection::ptr &conn, const BaseMessage::ptr &req,
                      BaseMessage::ptr &rsp, int timeout_ms = kDefaultTimeoutMs)
            {
                AsyncResponse rsp_future;
                if (!send(conn, req, rsp_future, timeout_ms))
                {
                    return false;
                }
                rsp = rsp_future.get();
                return (rsp != nullptr);
            }

            bool send(const BaseConnection::ptr &conn, const BaseMessage::ptr &req,
                      const ResponseCallback &cb, int timeout_ms = kDefaultTimeoutMs)
            {
                if (!conn || !conn->connected())
                {
                    ELOG("Send failed: connection is not active!");
                    return false;
                }
                PendingCall::ptr call = addPending(conn, req, RType::REQ_CALLBACK, cb, timeout_ms);
                if (!call)
                {
                    ELOG("Failed to register pending callback call!");
                    return false;
                }
                if (!conn->connected())
                {
                    takePending(req->rid());
                    ELOG("Callback send aborted: connection closed during registration!");
                    return false;
                }
                if (!conn->send(req))
                {
                    takePending(req->rid());
                    ELOG("Callback send failed (oversized frame or closed connection) for rid: %s", req->rid().c_str());
                    return false;
                }
                return true;
            }

            size_t pendingCount()
            {
                std::unique_lock<std::mutex> lock(_mutex);
                return _pending_calls.size();
            }

        private:
            static BaseMessage::ptr makeErrorResponse(const BaseMessage::ptr &req, RCode code)
            {
                if (!req)
                {
                    return BaseMessage::ptr();
                }
                switch (req->mtype())
                {
                case MType::REQ_RPC:
                {
                    auto rsp = MessageFactory::create<RpcResponse>();
                    rsp->setId(req->rid());
                    rsp->setMType(MType::RSP_RPC);
                    rsp->setRCode(code);
                    return rsp;
                }
                case MType::REQ_SERVICE:
                {
                    auto rsp = MessageFactory::create<ServiceResponse>();
                    rsp->setId(req->rid());
                    rsp->setMType(MType::RSP_SERVICE);
                    rsp->setRCode(code);
                    rsp->setOptype(ServiceOptype::SERVICE_UNKNOWN);
                    return rsp;
                }
                case MType::REQ_TOPIC:
                {
                    auto rsp = MessageFactory::create<TopicResponse>();
                    rsp->setId(req->rid());
                    rsp->setMType(MType::RSP_TOPIC);
                    rsp->setRCode(code);
                    return rsp;
                }
                case MType::REQ_HEARTBEAT:
                {
                    auto rsp = MessageFactory::create<HeartbeatResponse>();
                    rsp->setId(req->rid());
                    rsp->setMType(MType::RSP_HEARTBEAT);
                    rsp->setRCode(code);
                    return rsp;
                }
                default:
                    return BaseMessage::ptr();
                }
            }

            static void completeCall(const PendingCall::ptr &call, const BaseMessage::ptr &msg)
            {
                if (!call)
                {
                    return;
                }
                if (call->rtype == RType::REQ_ASYNC)
                {
                    call->promise.set_value(msg);
                }
                else if (call->rtype == RType::REQ_CALLBACK)
                {
                    if (call->callback)
                    {
                        call->callback(msg);
                    }
                }
            }

            PendingCall::ptr addPending(const BaseConnection::ptr &conn, const BaseMessage::ptr &req,
                                        RType rtype, const ResponseCallback &cb, int timeout_ms)
            {
                auto call = std::make_shared<PendingCall>();
                call->conn = conn;
                call->request = req;
                call->rtype = rtype;
                if (rtype == RType::REQ_CALLBACK && cb)
                {
                    call->callback = cb;
                }
                if (timeout_ms > 0)
                {
                    call->has_deadline = true;
                    call->deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
                }
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    if (_stopping)
                    {
                        return PendingCall::ptr();
                    }
                    _pending_calls[req->rid()] = call;
                }
                if (call->has_deadline)
                {
                    _cv.notify_one();
                }
                return call;
            }

            PendingCall::ptr takePending(const std::string &rid)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _pending_calls.find(rid);
                if (it == _pending_calls.end())
                {
                    return PendingCall::ptr();
                }
                PendingCall::ptr call = it->second;
                _pending_calls.erase(it);
                return call;
            }

            void timeoutLoop()
            {
                while (true)
                {
                    std::vector<PendingCall::ptr> expired;
                    {
                        std::unique_lock<std::mutex> lock(_mutex);
                        while (true)
                        {
                            if (_stopping)
                            {
                                return;
                            }
                            bool has_any_deadline = false;
                            Clock::time_point earliest = Clock::time_point::max();
                            Clock::time_point now = Clock::now();
                            for (auto it = _pending_calls.begin(); it != _pending_calls.end();)
                            {
                                if (it->second->has_deadline)
                                {
                                    if (it->second->deadline <= now)
                                    {
                                        expired.push_back(it->second);
                                        it = _pending_calls.erase(it);
                                        continue;
                                    }
                                    if (!has_any_deadline || it->second->deadline < earliest)
                                    {
                                        has_any_deadline = true;
                                        earliest = it->second->deadline;
                                    }
                                }
                                ++it;
                            }
                            if (!expired.empty())
                            {
                                break;
                            }
                            if (!has_any_deadline)
                            {
                                _cv.wait(lock);
                            }
                            else
                            {
                                _cv.wait_until(lock, earliest);
                            }
                        }
                    }

                    for (auto &call : expired)
                    {
                        ELOG("Request timed out for rid: %s", call->request->rid().c_str());
                        completeCall(call, makeErrorResponse(call->request, RCode::RCODE_TIMEOUT));
                    }
                }
            }

        private:
            std::mutex _mutex;
            std::condition_variable _cv;
            bool _stopping;
            std::unordered_map<std::string, PendingCall::ptr> _pending_calls;
            std::thread _timeout_thread;
        };
    } // namespace client
} // namespace rpc
