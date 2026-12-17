#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "rpc/common/logger.hpp"
#include "rpc/protocol/message.hpp"
#include "rpc/transport/transport.hpp"

namespace rpc
{
    namespace server
    {
        class TopicBroker
        {
        public:
            using ptr = std::shared_ptr<TopicBroker>;

            void onTopicRequest(const BaseConnection::ptr &conn, const TopicRequest::ptr &msg)
            {
                bool ret = true;
                switch (msg->optype())
                {
                case TopicOptype::TOPIC_CREATE:
                    topicCreate(msg);
                    break;
                case TopicOptype::TOPIC_REMOVE:
                    topicRemove(msg);
                    break;
                case TopicOptype::TOPIC_SUBSCRIBE:
                    ret = topicSubscribe(conn, msg);
                    break;
                case TopicOptype::TOPIC_CANCEL:
                    topicCancel(conn, msg);
                    break;
                case TopicOptype::TOPIC_PUBLISH:
                    ret = topicPublish(msg);
                    break;
                default:
                    sendErrorResponse(conn, msg, RCode::RCODE_INVALID_OPTYPE);
                    return;
                }
                if (!ret)
                {
                    sendErrorResponse(conn, msg, RCode::RCODE_NOT_FOUND_TOPIC);
                    return;
                }
                sendOkResponse(conn, msg);
            }

            void onShutdown(const BaseConnection::ptr &conn)
            {
                std::vector<Topic::ptr> topics;
                Subscriber::ptr subscriber;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _subscribers.find(conn);
                    if (it == _subscribers.end())
                    {
                        return;
                    }
                    subscriber = it->second;
                    _subscribers.erase(it);
                }

                auto topic_names = subscriber->snapshotTopics();
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    for (const auto &topic_name : topic_names)
                    {
                        auto topic_it = _topics.find(topic_name);
                        if (topic_it != _topics.end())
                        {
                            topics.push_back(topic_it->second);
                        }
                    }
                }
                for (const auto &topic : topics)
                {
                    topic->removeSubscriber(subscriber);
                }
            }

        private:
            struct Subscriber
            {
                using ptr = std::shared_ptr<Subscriber>;
                std::mutex _mutex;
                BaseConnection::ptr conn;
                std::unordered_set<std::string> topics;

                explicit Subscriber(const BaseConnection::ptr &c) : conn(c) {}

                void appendTopic(const std::string &topic_name)
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    topics.insert(topic_name);
                }

                void removeTopic(const std::string &topic_name)
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    topics.erase(topic_name);
                }

                std::unordered_set<std::string> snapshotTopics()
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    return topics;
                }
            };

            struct Topic
            {
                using ptr = std::shared_ptr<Topic>;
                std::mutex _mutex;
                std::string topic_name;
                std::unordered_set<Subscriber::ptr> subscribers;

                explicit Topic(const std::string &name) : topic_name(name) {}

                void appendSubscriber(const Subscriber::ptr &subscriber)
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    subscribers.insert(subscriber);
                }

                void removeSubscriber(const Subscriber::ptr &subscriber)
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    subscribers.erase(subscriber);
                }

                std::unordered_set<Subscriber::ptr> snapshotSubscribers()
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    return subscribers;
                }

                void pushMessage(const BaseMessage::ptr &msg)
                {
                    auto subs = snapshotSubscribers();
                    for (const auto &subscriber : subs)
                    {
                        subscriber->conn->send(msg);
                    }
                }
            };

            static void sendErrorResponse(const BaseConnection::ptr &conn, const TopicRequest::ptr &msg, RCode rcode)
            {
                auto msg_rsp = MessageFactory::create<TopicResponse>();
                msg_rsp->setId(msg->rid());
                msg_rsp->setMType(MType::RSP_TOPIC);
                msg_rsp->setRCode(rcode);
                conn->send(msg_rsp);
            }

            static void sendOkResponse(const BaseConnection::ptr &conn, const TopicRequest::ptr &msg)
            {
                auto msg_rsp = MessageFactory::create<TopicResponse>();
                msg_rsp->setId(msg->rid());
                msg_rsp->setMType(MType::RSP_TOPIC);
                msg_rsp->setRCode(RCode::RCODE_OK);
                conn->send(msg_rsp);
            }

            void topicCreate(const TopicRequest::ptr &msg)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                const std::string topic_name = msg->topicKey();
                if (_topics.find(topic_name) == _topics.end())
                {
                    _topics[topic_name] = std::make_shared<Topic>(topic_name);
                }
            }

            void topicRemove(const TopicRequest::ptr &msg)
            {
                std::string topic_name = msg->topicKey();
                Topic::ptr topic;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _topics.find(topic_name);
                    if (it == _topics.end())
                    {
                        return;
                    }
                    topic = it->second;
                    _topics.erase(it);
                }
                auto subscribers = topic->snapshotSubscribers();
                for (const auto &subscriber : subscribers)
                {
                    subscriber->removeTopic(topic_name);
                }
            }

            bool topicSubscribe(const BaseConnection::ptr &conn, const TopicRequest::ptr &msg)
            {
                Topic::ptr topic;
                Subscriber::ptr subscriber;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto topic_it = _topics.find(msg->topicKey());
                    if (topic_it == _topics.end())
                    {
                        return false;
                    }
                    topic = topic_it->second;
                    auto sub_it = _subscribers.find(conn);
                    if (sub_it != _subscribers.end())
                    {
                        subscriber = sub_it->second;
                    }
                    else
                    {
                        subscriber = std::make_shared<Subscriber>(conn);
                        _subscribers[conn] = subscriber;
                    }
                }
                topic->appendSubscriber(subscriber);
                subscriber->appendTopic(msg->topicKey());
                return true;
            }

            void topicCancel(const BaseConnection::ptr &conn, const TopicRequest::ptr &msg)
            {
                Topic::ptr topic;
                Subscriber::ptr subscriber;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto topic_it = _topics.find(msg->topicKey());
                    if (topic_it != _topics.end())
                    {
                        topic = topic_it->second;
                    }
                    auto sub_it = _subscribers.find(conn);
                    if (sub_it != _subscribers.end())
                    {
                        subscriber = sub_it->second;
                    }
                }
                if (subscriber)
                {
                    subscriber->removeTopic(msg->topicKey());
                }
                if (topic && subscriber)
                {
                    topic->removeSubscriber(subscriber);
                }
            }

            bool topicPublish(const TopicRequest::ptr &msg)
            {
                Topic::ptr topic;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto topic_it = _topics.find(msg->topicKey());
                    if (topic_it == _topics.end())
                    {
                        return false;
                    }
                    topic = topic_it->second;
                }
                topic->pushMessage(msg);
                return true;
            }

        private:
            std::mutex _mutex;
            std::unordered_map<std::string, Topic::ptr> _topics;
            std::unordered_map<BaseConnection::ptr, Subscriber::ptr> _subscribers;
        };
    } // namespace server
} // namespace rpc
