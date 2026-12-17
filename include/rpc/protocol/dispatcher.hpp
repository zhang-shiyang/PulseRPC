#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>

#include "rpc/common/logger.hpp"
#include "rpc/protocol/message.hpp"
#include "rpc/transport/transport.hpp"

namespace rpc
{
    class Callback
    {
    public:
        using ptr = std::shared_ptr<Callback>;

        virtual ~Callback() = default;
        virtual void onMessage(const BaseConnection::ptr &conn, BaseMessage::ptr &msg) = 0;
    };

    template <class T>
    class CallbackT : public Callback
    {
    public:
        using ptr = std::shared_ptr<CallbackT<T>>;
        using MessageCallback = std::function<void(const BaseConnection::ptr &conn, std::shared_ptr<T> &msg)>;

        explicit CallbackT(const MessageCallback &handler) : _handler(handler) {}

        void onMessage(const BaseConnection::ptr &conn, BaseMessage::ptr &msg) override
        {
            auto type_msg = std::dynamic_pointer_cast<T>(msg);
            if (!type_msg)
            {
                ELOG("Failed to cast message (mtype=%d) to target handler type!", static_cast<int>(msg->mtype()));
                return;
            }
            _handler(conn, type_msg);
        }

    private:
        MessageCallback _handler;
    };

    class Dispatcher
    {
    public:
        using ptr = std::shared_ptr<Dispatcher>;

        template <typename T>
        void registerHandler(MType mtype, const typename CallbackT<T>::MessageCallback &handler)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _handlers[mtype] = std::make_shared<CallbackT<T>>(handler);
        }

        void onMessage(const BaseConnection::ptr &conn, BaseMessage::ptr &msg)
        {
            Callback::ptr handler;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _handlers.find(msg->mtype());
                if (it != _handlers.end())
                {
                    handler = it->second;
                }
            }
            if (handler)
            {
                handler->onMessage(conn, msg);
                return;
            }
            ELOG("Received unhandled message type: %d", static_cast<int>(msg->mtype()));
            conn->shutdown();
        }

    private:
        std::mutex _mutex;
        std::unordered_map<MType, Callback::ptr> _handlers;
    };
} // namespace rpc
