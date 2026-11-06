"""Only the browser fixture imports this app; the quote is a controlled input."""
from contextlib import asynccontextmanager
from types import SimpleNamespace

from apps.api.src.main import create_app
from tests.market_consumer_support import bar


app=create_app()
original_lifespan=app.router.lifespan_context


@asynccontextmanager
async def lifespan(application):
    async with original_lifespan(application):
        async def controlled_quote(*args,**kwargs):
            return SimpleNamespace(bars=(bar(),),observed_at=bar().close_time)
        application.state.market_services.query_bars.execute=controlled_quote
        yield


app.router.lifespan_context=lifespan
