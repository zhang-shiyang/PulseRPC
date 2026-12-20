#pragma once

#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include "rpc/client/call_manager.hpp"
#include "rpc/common/logger.hpp"
#include "rpc/common/utils.hpp"
#include "rpc/protocol/message.hpp"

namespace rpc
{
    namespace client
    {
        class TopicSubscriber
        {
        public:
            using ptr = std::shared_ptr<TopicSubscriber>;
            using SubCallback = std::function<void(const std::string &key, const std::string &msg)>;

            explicit TopicSubscriber(const CallManager::ptr &call_manager) : _call_manager(call_manager) {}

            bool create(const BaseConnection::ptr &conn, const std::string &key)
            {
                return sendTopicRequest(conn, key, TopicOptype::TOPIC_CREATE);
            }

            bool remove(const BaseConnection::ptr &conn, const std::string &key)
            {
                return sendTopicRequest(conn, key, TopicOptype::TOPIC_REMOVE);
            }

            bool subscribe(const BaseConnection::ptr &conn, const std::string &key, const SubCallback &cb)
            {
                addSubscribe(key, cb);
                if (!sendTopicRequest(conn, key, TopicOptype::TOPIC_SUBSCRIBE))
                {
                    delSubscribe(key);
                    return false;
                }
                return true;
            }

            bool cancel(const BaseConnection::ptr &conn, const std::string &key)
            {
                delSubscribe(key);
                return sendTopicRequest(conn, key, TopicOptype::TOPIC_CANCEL);
            }

            bool publish(const BaseConnection::ptr &conn, const std::string &key, const std::string &msg)
            {
                return sendTopicRequest(conn, key, TopicOptype::TOPIC_PUBLISH, msg);
            }

            void onPublish(const BaseConnection::ptr &conn, const TopicRequest::ptr &msg)
            {
                (void)conn;
                if (msg->optype() != TopicOptype::TOPIC_PUBLISH)
                {
                    ELOG("Unexpected topic push optype: %d", static_cast<int>(msg->optype()));
                    return;
                }
                std::string topic_key = msg->topicKey();
                std::string topic_msg = msg->topicMsg();
                SubCallback callback = getSubscribe(topic_key);
                if (!callback)
                {
                    ELOG("No local callback registered for topic: %s", topic_key.c_str());
                    return;
                }
                try
                {
                    callback(topic_key, topic_msg);
                }
                catch (const std::exception &e)
                {
                    ELOG("Exception in topic subscriber callback for '%s': %s", topic_key.c_str(), e.what());
                }
                catch (...)
                {
                    ELOG("Unknown exception in topic subscriber callback for '%s'", topic_key.c_str());
                }
            }

        private:
            void addSubscribe(const std::string &key, const SubCallback &cb)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _topic_callbacks[key] = cb;
            }

            void delSubscribe(const std::string &key)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _topic_callbacks.erase(key);
            }

            SubCallback getSubscribe(const std::string &key)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _topic_callbacks.find(key);
                if (it == _topic_callbacks.end())
                {
                    return SubCallback();
                }
                return it->second;
            }

            bool sendTopicRequest(const BaseConnection::ptr &conn, const std::string &key,
                                  TopicOptype type, const std::string &msg = "")
            {
                auto msg_req = MessageFactory::create<TopicRequest>();
                msg_req->setId(UuidGenerator::next());
                msg_req->setMType(MType::REQ_TOPIC);
                msg_req->setOptype(type);
                msg_req->setTopicKey(key);
                if (type == TopicOptype::TOPIC_PUBLISH)
                {
                    msg_req->setTopicMsg(msg);
                }

                BaseMessage::ptr msg_rsp;
                if (!_call_manager->send(conn, msg_req, msg_rsp))
                {
                    ELOG("Topic request failed for topic: %s", key.c_str());
                    return false;
                }
                auto topic_rsp_msg = std::dynamic_pointer_cast<TopicResponse>(msg_rsp);
                if (!topic_rsp_msg)
                {
                    ELOG("Failed to cast topic response to TopicResponse!");
                    return false;
                }
                if (topic_rsp_msg->rcode() != RCode::RCODE_OK)
                {
                    ELOG("Topic operation error: %s", errReason(topic_rsp_msg->rcode()).c_str());
                    return false;
                }
                return true;
            }

        private:
            std::mutex _mutex;
            std::unordered_map<std::string, SubCallback> _topic_callbacks;
            CallManager::ptr _call_manager;
        };
    } // namespace client
} // namespace rpc
