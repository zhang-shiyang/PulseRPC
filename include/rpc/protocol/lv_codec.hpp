#pragma once

#include <arpa/inet.h>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "rpc/common/logger.hpp"
#include "rpc/protocol/message.hpp"
#include "rpc/transport/transport.hpp"

namespace rpc
{
    // Length-Value framing protocol:
    // | total_len (4B) | mtype (4B) | idlen (4B) | rid (idlen B) | body (JSON) |
    class LVProtocol : public BaseProtocol
    {
    public:
        using ptr = std::shared_ptr<LVProtocol>;

        bool canProcessed(const BaseBuffer::ptr &buf) override
        {
            if (buf->readableSize() < lenFieldsLength)
            {
                return false;
            }
            int32_t total_len = buf->peekInt32();
            if (total_len < static_cast<int32_t>(mtypeFieldsLength + idlenFieldsLength) ||
                static_cast<size_t>(total_len) > maxFrameSize)
            {
                // Let onMessage() reject the malformed frame and trigger connection shutdown.
                return true;
            }
            return buf->readableSize() >= (static_cast<size_t>(total_len) + lenFieldsLength);
        }

        bool onMessage(const BaseBuffer::ptr &buf, BaseMessage::ptr &msg) override
        {
            if (buf->readableSize() < lenFieldsLength + mtypeFieldsLength + idlenFieldsLength)
            {
                ELOG("Frame header incomplete!");
                return false;
            }
            int32_t total_len = buf->readInt32();
            if (total_len < static_cast<int32_t>(mtypeFieldsLength + idlenFieldsLength) ||
                static_cast<size_t>(total_len) > maxFrameSize)
            {
                ELOG("Invalid frame total_len: %d", total_len);
                return false;
            }
            MType mtype = static_cast<MType>(buf->readInt32());
            int32_t idlen = buf->readInt32();
            int32_t max_payload_len = total_len - static_cast<int32_t>(mtypeFieldsLength + idlenFieldsLength);
            if (idlen < 0 || idlen > max_payload_len)
            {
                ELOG("Invalid frame lengths: total_len=%d, idlen=%d, max_payload=%d",
                     total_len, idlen, max_payload_len);
                return false;
            }
            int32_t body_len = max_payload_len - idlen;

            std::string id = buf->retrieveAsString(static_cast<size_t>(idlen));
            std::string body = buf->retrieveAsString(static_cast<size_t>(body_len));

            msg = MessageFactory::create(mtype);
            if (!msg)
            {
                ELOG("Failed to create message for mtype=%d", static_cast<int>(mtype));
                return false;
            }
            if (!msg->unserialize(body))
            {
                ELOG("Failed to unserialize message body!");
                return false;
            }
            msg->setId(id);
            msg->setMType(mtype);
            if (!msg->check())
            {
                ELOG("Message validation failed for mtype=%d, rid=%s", static_cast<int>(mtype), id.c_str());
                return false;
            }
            return true;
        }

        std::string serialize(const BaseMessage::ptr &msg) override
        {
            if (!msg)
            {
                return std::string();
            }
            std::string body = msg->serialize();
            std::string id = msg->rid();
            size_t payload_len = mtypeFieldsLength + idlenFieldsLength + id.size() + body.size();
            if (payload_len > maxFrameSize)
            {
                ELOG("Refusing to serialize oversized frame: %zu bytes (max %zu bytes)!",
                     payload_len, maxFrameSize);
                return std::string();
            }
            int32_t mtype = htonl(static_cast<int32_t>(msg->mtype()));
            int32_t idlen = htonl(static_cast<int32_t>(id.size()));
            int32_t h_total_len = static_cast<int32_t>(payload_len);
            int32_t n_total_len = htonl(h_total_len);

            std::string result;
            result.reserve(lenFieldsLength + payload_len);
            result.append(reinterpret_cast<const char *>(&n_total_len), lenFieldsLength);
            result.append(reinterpret_cast<const char *>(&mtype), mtypeFieldsLength);
            result.append(reinterpret_cast<const char *>(&idlen), idlenFieldsLength);
            result.append(id);
            result.append(body);
            return result;
        }

    private:
        static constexpr size_t lenFieldsLength = 4;
        static constexpr size_t mtypeFieldsLength = 4;
        static constexpr size_t idlenFieldsLength = 4;
        static constexpr size_t maxFrameSize = (1u << 20); // 1 MB
    };

    class ProtocolFactory
    {
    public:
        template <typename... Args>
        static BaseProtocol::ptr create(Args &&...args)
        {
            return std::make_shared<LVProtocol>(std::forward<Args>(args)...);
        }
    };
} // namespace rpc
