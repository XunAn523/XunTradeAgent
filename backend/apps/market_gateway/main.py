"""Market Gateway composition root; domain code remains in platforms.data_hub."""

from apps.market_gateway.bootstrap import build_services


def main() -> None:
    services = build_services()
    print(
        "Market Gateway configured with providers: "
        + ", ".join(provider.provider_id for provider in services.providers.list())
    )


if __name__ == "__main__":
    main()
