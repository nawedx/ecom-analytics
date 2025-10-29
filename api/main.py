"""
E-Commerce Real-Time Analytics API

FastAPI application providing analytics endpoints.
"""

from typing import Optional
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Histogram, make_asgi_app, REGISTRY
from contextlib import asynccontextmanager

from api.config import config
from api.queries import AnalyticsQueries


# Prometheus metrics - handle duplicate registrations gracefully
try:
    api_requests = Counter(
        'api_requests_total',
        'Total API requests',
        ['method', 'endpoint', 'status']
    )
except ValueError:
    # Metric already registered, get existing one
    api_requests = REGISTRY._names_to_collectors['api_requests_total']

try:
    api_duration = Histogram(
        'api_request_duration_seconds',
        'API request duration in seconds',
        ['endpoint']
    )
except ValueError:
    # Metric already registered, get existing one
    api_duration = REGISTRY._names_to_collectors['api_request_duration_seconds']


# Global query executor
queries: Optional[AnalyticsQueries] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifecycle manager for startup and shutdown"""
    global queries
    
    # Startup
    print("Initializing ClickHouse connection...")
    queries = AnalyticsQueries()
    print("✓ API ready")
    
    yield
    
    # Shutdown
    print("\nShutting down...")
    if queries:
        queries.close()
    print("✓ Shutdown complete")


# Create FastAPI app
app = FastAPI(
    title=config.api_title,
    version=config.api_version,
    description="Real-time analytics API for e-commerce event data",
    lifespan=lifespan
)


# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=config.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Mount Prometheus metrics endpoint at /prometheus to avoid conflict with /metrics/* routes
metrics_app = make_asgi_app()
app.mount("/prometheus", metrics_app)


@app.get("/")
async def root():
    """Root endpoint"""
    return {
        "service": "E-Commerce Real-Time Analytics API",
        "version": config.api_version,
        "status": "healthy",
        "endpoints": {
            "docs": "/docs",
            "prometheus": "/prometheus",
            "health": "/health",
            "realtime": "/metrics/realtime",
            "summary": "/metrics/summary",
            "top_products": "/products/top",
            "categories": "/categories/performance",
            "events": "/events/count"
        }
    }


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    try:
        # Test ClickHouse connection
        count = queries.get_events_count()
        
        return {
            "status": "healthy",
            "clickhouse": "connected",
            "total_events": count.get('total_events', 0)
        }
    except Exception as e:
        api_requests.labels(method='GET', endpoint='/health', status='error').inc()
        raise HTTPException(status_code=503, detail=f"Service unhealthy: {str(e)}")


@app.get("/metrics/realtime")
async def get_realtime_metrics(
    minutes: int = Query(default=5, ge=1, le=60, description="Minutes to look back")
):
    """
    Get real-time metrics for the last N minutes
    
    - **minutes**: Number of minutes to analyze (1-60)
    
    Returns event counts, throughput, revenue, and user metrics.
    """
    try:
        with api_duration.labels(endpoint='/metrics/realtime').time():
            result = queries.get_realtime_summary(minutes=minutes)
            api_requests.labels(method='GET', endpoint='/metrics/realtime', status='success').inc()
            return result
    except Exception as e:
        api_requests.labels(method='GET', endpoint='/metrics/realtime', status='error').inc()
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/metrics/summary")
async def get_summary_metrics():
    """
    Get overall summary metrics
    
    Returns aggregated statistics across all time.
    """
    try:
        with api_duration.labels(endpoint='/metrics/summary').time():
            result = queries.get_overall_summary()
            api_requests.labels(method='GET', endpoint='/metrics/summary', status='success').inc()
            return result
    except Exception as e:
        api_requests.labels(method='GET', endpoint='/metrics/summary', status='error').inc()
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/products/top")
async def get_top_products(
    limit: int = Query(default=10, ge=1, le=100, description="Number of products to return"),
    hours: int = Query(default=1, ge=1, le=24, description="Hours to look back")
):
    """
    Get top performing products
    
    - **limit**: Number of products to return (1-100)
    - **hours**: Number of hours to analyze (1-24)
    
    Returns products sorted by purchases and revenue.
    """
    try:
        with api_duration.labels(endpoint='/products/top').time():
            result = queries.get_top_products(limit=limit, hours=hours)
            api_requests.labels(method='GET', endpoint='/products/top', status='success').inc()
            return {
                "products": result,
                "limit": limit,
                "hours": hours,
                "count": len(result)
            }
    except Exception as e:
        api_requests.labels(method='GET', endpoint='/products/top', status='error').inc()
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/categories/performance")
async def get_category_performance(
    hours: int = Query(default=1, ge=1, le=24, description="Hours to look back")
):
    """
    Get performance metrics by category
    
    - **hours**: Number of hours to analyze (1-24)
    
    Returns metrics for each product category.
    """
    try:
        with api_duration.labels(endpoint='/categories/performance').time():
            result = queries.get_category_performance(hours=hours)
            api_requests.labels(method='GET', endpoint='/categories/performance', status='success').inc()
            return {
                "categories": result,
                "hours": hours,
                "count": len(result)
            }
    except Exception as e:
        api_requests.labels(method='GET', endpoint='/categories/performance', status='error').inc()
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/events/count")
async def get_events_count():
    """
    Get total event count
    
    Returns the total number of events in the database.
    """
    try:
        with api_duration.labels(endpoint='/events/count').time():
            result = queries.get_events_count()
            api_requests.labels(method='GET', endpoint='/events/count', status='success').inc()
            return result
    except Exception as e:
        api_requests.labels(method='GET', endpoint='/events/count', status='error').inc()
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/events/by-type")
async def get_events_by_type(
    hours: int = Query(default=24, ge=1, le=168, description="Hours to look back")
):
    """
    Get event counts grouped by type
    
    - **hours**: Number of hours to analyze (1-168)
    
    Returns event counts for each event type.
    """
    try:
        with api_duration.labels(endpoint='/events/by-type').time():
            result = queries.get_events_by_type(hours=hours)
            api_requests.labels(method='GET', endpoint='/events/by-type', status='success').inc()
            return {
                "event_types": result,
                "hours": hours,
                "count": len(result)
            }
    except Exception as e:
        api_requests.labels(method='GET', endpoint='/events/by-type', status='error').inc()
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "api.main:app",
        host=config.api_host,
        port=config.api_port,
        reload=False  # Set to False to avoid Prometheus metric registration issues
    )
