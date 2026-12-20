#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>

#include <json/json.h>

#include "rpc/server/service_router.hpp"

namespace rpc
{
    namespace detail
    {
        template <size_t... Is>
        struct IndexSeq {};

        template <size_t N, size_t... Is>
        struct MakeIndexSeq : MakeIndexSeq<N - 1, N - 1, Is...> {};

        template <size_t... Is>
        struct MakeIndexSeq<0, Is...>
        {
            using type = IndexSeq<Is...>;
        };

        template <typename T>
        struct DecayType
        {
            using type = typename std::decay<T>::type;
        };

        template <typename F>
        struct FunctionTraits : FunctionTraits<decltype(&std::remove_reference<F>::type::operator())> {};

        template <typename R, typename... Args>
        struct FunctionTraits<R (*)(Args...)>
        {
            using ReturnType = R;
            using ArgsTuple = std::tuple<typename DecayType<Args>::type...>;
            static constexpr size_t kArity = sizeof...(Args);
        };

        template <typename R, typename... Args>
        struct FunctionTraits<R(Args...)>
        {
            using ReturnType = R;
            using ArgsTuple = std::tuple<typename DecayType<Args>::type...>;
            static constexpr size_t kArity = sizeof...(Args);
        };

        template <typename C, typename R, typename... Args>
        struct FunctionTraits<R (C::*)(Args...) const>
        {
            using ReturnType = R;
            using ArgsTuple = std::tuple<typename DecayType<Args>::type...>;
            static constexpr size_t kArity = sizeof...(Args);
        };

        template <typename C, typename R, typename... Args>
        struct FunctionTraits<R (C::*)(Args...)>
        {
            using ReturnType = R;
            using ArgsTuple = std::tuple<typename DecayType<Args>::type...>;
            static constexpr size_t kArity = sizeof...(Args);
        };

        template <typename R, typename... Args>
        struct FunctionTraits<std::function<R(Args...)>>
        {
            using ReturnType = R;
            using ArgsTuple = std::tuple<typename DecayType<Args>::type...>;
            static constexpr size_t kArity = sizeof...(Args);
        };
    } // namespace detail

    template <typename T>
    struct JsonCodec;

    template <>
    struct JsonCodec<bool>
    {
        static constexpr server::VType kVType = server::VType::BOOL;
        static Json::Value toJson(bool v) { return Json::Value(v); }
        static bool fromJson(const Json::Value &val, bool &out)
        {
            if (!val.isBool()) return false;
            out = val.asBool();
            return true;
        }
    };

    template <>
    struct JsonCodec<int>
    {
        static constexpr server::VType kVType = server::VType::INTEGRAL;
        static Json::Value toJson(int v) { return Json::Value(v); }
        static bool fromJson(const Json::Value &val, int &out)
        {
            if (!val.isIntegral()) return false;
            out = val.asInt();
            return true;
        }
    };

    template <>
    struct JsonCodec<int64_t>
    {
        static constexpr server::VType kVType = server::VType::INTEGRAL;
        static Json::Value toJson(int64_t v) { return Json::Value(static_cast<Json::Int64>(v)); }
        static bool fromJson(const Json::Value &val, int64_t &out)
        {
            if (!val.isIntegral()) return false;
            out = static_cast<int64_t>(val.asInt64());
            return true;
        }
    };

    template <>
    struct JsonCodec<uint32_t>
    {
        static constexpr server::VType kVType = server::VType::INTEGRAL;
        static Json::Value toJson(uint32_t v) { return Json::Value(static_cast<Json::UInt>(v)); }
        static bool fromJson(const Json::Value &val, uint32_t &out)
        {
            if (!val.isIntegral()) return false;
            out = static_cast<uint32_t>(val.asUInt());
            return true;
        }
    };

    template <>
    struct JsonCodec<uint64_t>
    {
        static constexpr server::VType kVType = server::VType::INTEGRAL;
        static Json::Value toJson(uint64_t v) { return Json::Value(static_cast<Json::UInt64>(v)); }
        static bool fromJson(const Json::Value &val, uint64_t &out)
        {
            if (!val.isIntegral()) return false;
            out = static_cast<uint64_t>(val.asUInt64());
            return true;
        }
    };

    template <>
    struct JsonCodec<float>
    {
        static constexpr server::VType kVType = server::VType::NUMERIC;
        static Json::Value toJson(float v) { return Json::Value(static_cast<double>(v)); }
        static bool fromJson(const Json::Value &val, float &out)
        {
            if (!val.isNumeric()) return false;
            out = static_cast<float>(val.asDouble());
            return true;
        }
    };

    template <>
    struct JsonCodec<double>
    {
        static constexpr server::VType kVType = server::VType::NUMERIC;
        static Json::Value toJson(double v) { return Json::Value(v); }
        static bool fromJson(const Json::Value &val, double &out)
        {
            if (!val.isNumeric()) return false;
            out = val.asDouble();
            return true;
        }
    };

    template <>
    struct JsonCodec<std::string>
    {
        static constexpr server::VType kVType = server::VType::STRING;
        static Json::Value toJson(const std::string &v) { return Json::Value(v); }
        static bool fromJson(const Json::Value &val, std::string &out)
        {
            if (!val.isString()) return false;
            out = val.asString();
            return true;
        }
    };

    template <>
    struct JsonCodec<const char *>
    {
        static constexpr server::VType kVType = server::VType::STRING;
        static Json::Value toJson(const char *v) { return Json::Value(v ? v : ""); }
    };

    template <>
    struct JsonCodec<Json::Value>
    {
        static constexpr server::VType kVType = server::VType::ANY;
        static Json::Value toJson(const Json::Value &v) { return v; }
        static bool fromJson(const Json::Value &val, Json::Value &out)
        {
            out = val;
            return true;
        }
    };

    template <>
    struct JsonCodec<void>
    {
        static constexpr server::VType kVType = server::VType::BOOL;
    };

    namespace detail
    {
        inline void packArgsImpl(Json::Value &, size_t) {}

        template <typename First, typename... Rest>
        void packArgsImpl(Json::Value &obj, size_t idx, First &&first, Rest &&...rest)
        {
            using T = typename DecayType<First>::type;
            obj["arg" + std::to_string(idx)] = JsonCodec<T>::toJson(std::forward<First>(first));
            packArgsImpl(obj, idx + 1, std::forward<Rest>(rest)...);
        }

        template <typename Tuple, size_t I, size_t N>
        struct RegisterParamsHelper
        {
            static void apply(server::MethodBuilder &builder)
            {
                using ArgT = typename std::tuple_element<I, Tuple>::type;
                builder.addParam("arg" + std::to_string(I), JsonCodec<ArgT>::kVType);
                RegisterParamsHelper<Tuple, I + 1, N>::apply(builder);
            }
        };

        template <typename Tuple, size_t N>
        struct RegisterParamsHelper<Tuple, N, N>
        {
            static void apply(server::MethodBuilder &) {}
        };

        template <typename T>
        T extractArg(const Json::Value &req, size_t idx)
        {
            T val{};
            JsonCodec<T>::fromJson(req["arg" + std::to_string(idx)], val);
            return val;
        }

        template <typename Func, typename Tuple, typename R>
        struct InvokeTypedDispatcher
        {
            template <size_t... Is>
            static void call(const Func &func, const Json::Value &req, Json::Value &rsp, IndexSeq<Is...>)
            {
                R ret = func(extractArg<typename std::tuple_element<Is, Tuple>::type>(req, Is)...);
                rsp = JsonCodec<typename DecayType<R>::type>::toJson(ret);
            }
        };

        template <typename Func, typename Tuple>
        struct InvokeTypedDispatcher<Func, Tuple, void>
        {
            template <size_t... Is>
            static void call(const Func &func, const Json::Value &req, Json::Value &rsp, IndexSeq<Is...>)
            {
                func(extractArg<typename std::tuple_element<Is, Tuple>::type>(req, Is)...);
                rsp = Json::Value(true);
            }
        };
    } // namespace detail

    template <typename... Args>
    Json::Value packTypedParams(Args &&...args)
    {
        Json::Value params(Json::objectValue);
        detail::packArgsImpl(params, 0, std::forward<Args>(args)...);
        return params;
    }

    template <typename Func>
    server::MethodDescriptor::ptr makeTypedMethod(const std::string &name, Func func)
    {
        using Traits = detail::FunctionTraits<Func>;
        using R = typename Traits::ReturnType;
        using Tuple = typename Traits::ArgsTuple;
        using Seq = typename detail::MakeIndexSeq<Traits::kArity>::type;

        server::MethodBuilder builder;
        builder.setMethodName(name);
        detail::RegisterParamsHelper<Tuple, 0, Traits::kArity>::apply(builder);
        builder.setReturnType(JsonCodec<typename detail::DecayType<R>::type>::kVType);
        builder.setCallback([func](const Json::Value &req, Json::Value &rsp) {
            detail::InvokeTypedDispatcher<Func, Tuple, R>::call(func, req, rsp, Seq{});
        });
        return builder.build();
    }
} // namespace rpc
