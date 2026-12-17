#pragma once

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <functional>
#include <netinet/in.h>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <unordered_map>

#include "rpc/common/logger.hpp"
#include "rpc/common/thread_pool.hpp"

namespace mini_http
{
    struct Request
    {
        std::string method;
        std::string path;
        std::unordered_map<std::string, std::string> query;
        std::unordered_map<std::string, std::string> headers;
        std::string body;
    };

    struct Response
    {
        int status = 200;
        std::string status_text = "OK";
        std::string content_type = "application/json; charset=utf-8";
        std::string body;

        void setJson(const std::string &json_body, int code = 200, const std::string &text = "OK")
        {
            status = code;
            status_text = text;
            content_type = "application/json; charset=utf-8";
            body = json_body;
        }

        void setHtml(const std::string &html_body, int code = 200, const std::string &text = "OK")
        {
            status = code;
            status_text = text;
            content_type = "text/html; charset=utf-8";
            body = html_body;
        }
    };

    class HttpServer
    {
    public:
        using Handler = std::function<void(const Request &, Response &)>;

        explicit HttpServer(int port, size_t workers = 4)
            : _port(port), _pool(workers) {}

        void route(const std::string &method, const std::string &path, Handler handler)
        {
            _routes[method + " " + path] = std::move(handler);
        }

        bool start()
        {
            int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
            if (listen_fd < 0)
            {
                ELOG("Failed to create HTTP socket!");
                return false;
            }
            int opt = 1;
            setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

            struct sockaddr_in addr;
            std::memset(&addr, 0, sizeof(addr));
            addr.sin_family = AF_INET;
            addr.sin_addr.s_addr = INADDR_ANY;
            addr.sin_port = htons(static_cast<uint16_t>(_port));

            if (bind(listen_fd, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)) < 0)
            {
                ELOG("Failed to bind HTTP port %d: %s", _port, std::strerror(errno));
                close(listen_fd);
                return false;
            }
            if (listen(listen_fd, 128) < 0)
            {
                ELOG("Failed to listen on HTTP port %d", _port);
                close(listen_fd);
                return false;
            }

            ILOG("HTTP Web Gateway listening on http://0.0.0.0:%d", _port);
            while (true)
            {
                int client_fd = accept(listen_fd, nullptr, nullptr);
                if (client_fd < 0)
                {
                    if (errno == EINTR) continue;
                    continue;
                }
                if (!_pool.enqueue([this, client_fd]() {
                        handleClient(client_fd);
                        close(client_fd);
                    }))
                {
                    close(client_fd);
                }
            }
            close(listen_fd);
            return true;
        }

    private:
        static std::string urlDecode(const std::string &src)
        {
            std::string out;
            out.reserve(src.size());
            for (size_t i = 0; i < src.size(); ++i)
            {
                if (src[i] == '%' && i + 2 < src.size())
                {
                    char hex[3] = {src[i + 1], src[i + 2], '\0'};
                    out.push_back(static_cast<char>(std::strtol(hex, nullptr, 16)));
                    i += 2;
                }
                else if (src[i] == '+')
                {
                    out.push_back(' ');
                }
                else
                {
                    out.push_back(src[i]);
                }
            }
            return out;
        }

        static void parseQuery(const std::string &qs, std::unordered_map<std::string, std::string> &out)
        {
            std::istringstream iss(qs);
            std::string pair;
            while (std::getline(iss, pair, '&'))
            {
                if (pair.empty()) continue;
                size_t eq = pair.find('=');
                if (eq == std::string::npos)
                {
                    out[urlDecode(pair)] = "";
                }
                else
                {
                    out[urlDecode(pair.substr(0, eq))] = urlDecode(pair.substr(eq + 1));
                }
            }
        }

        static bool readRequest(int fd, Request &req)
        {
            std::string raw;
            char buf[4096];
            size_t header_end = std::string::npos;
            size_t content_length = 0;

            while (header_end == std::string::npos)
            {
                ssize_t n = recv(fd, buf, sizeof(buf), 0);
                if (n <= 0) return false;
                raw.append(buf, static_cast<size_t>(n));
                header_end = raw.find("\r\n\r\n");
                if (raw.size() > 65536) return false;
            }

            std::string header_part = raw.substr(0, header_end);
            std::istringstream hss(header_part);
            std::string req_line;
            if (!std::getline(hss, req_line)) return false;
            if (!req_line.empty() && req_line.back() == '\r') req_line.pop_back();

            std::istringstream lss(req_line);
            std::string full_target, version;
            if (!(lss >> req.method >> full_target >> version)) return false;

            size_t qpos = full_target.find('?');
            if (qpos == std::string::npos)
            {
                req.path = full_target;
            }
            else
            {
                req.path = full_target.substr(0, qpos);
                parseQuery(full_target.substr(qpos + 1), req.query);
            }

            std::string line;
            while (std::getline(hss, line))
            {
                if (!line.empty() && line.back() == '\r') line.pop_back();
                size_t colon = line.find(':');
                if (colon == std::string::npos) continue;
                std::string k = line.substr(0, colon);
                std::string v = line.substr(colon + 1);
                while (!v.empty() && v.front() == ' ') v.erase(v.begin());
                for (char &c : k)
                {
                    if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
                }
                req.headers[k] = v;
                if (k == "content-length")
                {
                    content_length = static_cast<size_t>(std::strtoul(v.c_str(), nullptr, 10));
                    if (content_length > kMaxBodySize)
                    {
                        ELOG("HTTP request body too large: %zu bytes (max %zu)", content_length, kMaxBodySize);
                        return false;
                    }
                }
            }

            size_t body_start = header_end + 4;
            req.body = raw.substr(body_start);
            while (req.body.size() < content_length)
            {
                ssize_t n = recv(fd, buf, sizeof(buf), 0);
                if (n <= 0) break;
                req.body.append(buf, static_cast<size_t>(n));
            }
            if (req.body.size() > content_length)
            {
                req.body.resize(content_length);
            }
            return true;
        }

        static void sendAll(int fd, const std::string &data)
        {
            size_t sent = 0;
            while (sent < data.size())
            {
                ssize_t n = send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
                if (n <= 0) break;
                sent += static_cast<size_t>(n);
            }
        }

        void handleClient(int fd)
        {
            struct timeval tv;
            tv.tv_sec = 5;
            tv.tv_usec = 0;
            setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

            Request req;
            if (!readRequest(fd, req))
            {
                return;
            }

            Response rsp;
            if (req.method == "OPTIONS")
            {
                rsp.status = 204;
                rsp.status_text = "No Content";
            }
            else
            {
                auto it = _routes.find(req.method + " " + req.path);
                if (it != _routes.end())
                {
                    it->second(req, rsp);
                }
                else
                {
                    rsp.setJson("{\"error\":\"Not Found\"}", 404, "Not Found");
                }
            }

            std::ostringstream oss;
            oss << "HTTP/1.1 " << rsp.status << " " << rsp.status_text << "\r\n"
                << "Content-Type: " << rsp.content_type << "\r\n"
                << "Content-Length: " << rsp.body.size() << "\r\n"
                << "Access-Control-Allow-Origin: *\r\n"
                << "Access-Control-Allow-Methods: GET, POST, DELETE, OPTIONS\r\n"
                << "Access-Control-Allow-Headers: Content-Type\r\n"
                << "Connection: close\r\n\r\n"
                << rsp.body;
            sendAll(fd, oss.str());
        }

    private:
        static constexpr size_t kMaxBodySize = (1u << 20); // 1 MB
        int _port;
        rpc::ThreadPool _pool;
        std::unordered_map<std::string, Handler> _routes;
    };
} // namespace mini_http
