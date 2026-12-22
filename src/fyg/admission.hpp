#ifndef FYG_ADMISSION_HPP
#define FYG_ADMISSION_HPP

#include <concepts>
#include <cstddef>
#include <functional>
#include <string>
#include <vector>

#include <fyg/network_state.hpp>

namespace fyg {

/** A transport endpoint being considered for admission to the FyG network. */
struct peer_candidate {
    /** Index of the transport policy that discovered this endpoint. */
    std::size_t transport_index {};
    /** Transport-local endpoint identifier. */
    std::string endpoint;
    /** Identity claimed during the restricted handshake; all-zero if not yet known. */
    node_id claimed_identity {};
    /** Directly admitted peers that may be used for a validator bootstrap. */
    std::vector<node_id> trusted_peers;
    /** Fresh service capabilities advertised by already admitted direct peers. */
    struct trusted_service {
        node_id provider;
        capability_descriptor capability;
    };
    std::vector<trusted_service> trusted_services;
};

/** Final application decision for a discovered candidate. */
enum class admission_decision {
    accept,
    reject,
};

/** Completion callback used by asynchronous admission policies. */
using admission_callback = std::function<void(admission_decision)>;

/**
 * Compile-time requirements for an application-supplied asynchronous peer-admission policy.
 * A policy may complete inline or invoke the callback later; the node will process completion only from `poll()`. Candidate
 * service metadata is limited to fresh capabilities from already admitted peers, so validation cannot bootstrap through the
 * unaccepted candidate itself.
 */
template<class Policy>
concept admission_policy = requires(Policy& policy, peer_candidate candidate) {
    { policy.async_evaluate(candidate, admission_callback {}) } -> std::same_as<void>;
};

} // namespace fyg

#endif // FYG_ADMISSION_HPP