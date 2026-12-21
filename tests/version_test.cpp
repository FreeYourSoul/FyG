#include <fyg/version.hpp>

#include <string_view>

int main() {
  return std::string_view(fyg::version()) == "0.1.0" ? 0 : 1;
}
