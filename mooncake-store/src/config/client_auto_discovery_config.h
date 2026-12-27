#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace mooncake {

struct ClientAutoDiscoveryConfig {
    bool enabled = false;
    std::vector<std::string> filters;

    // Applies to Store-owned RDMA engines with either automatic or manual NICs.
    static std::optional<uint8_t> ReadRdmaTrafficClass();

    static ClientAutoDiscoveryConfig FromEnvironment(
        std::string_view protocol, bool device_names_configured);

    // Filters are loaded after the enabled state is applied so the existing
    // environment-read and diagnostic order remains unchanged.
    void LoadFiltersFromEnvironment();
};

}  // namespace mooncake
