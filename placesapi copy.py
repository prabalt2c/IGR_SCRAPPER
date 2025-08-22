from fastapi import FastAPI, Query, HTTPException
from motor.motor_asyncio import AsyncIOMotorClient
import math

app = FastAPI(
    title="Property Document API",
    description="API to search property documents by buyer name, Google place_id, or location proximity",
    version="1.1.0"
)

# MongoDB connection
MONGO_URI = "mongodb+srv://varshinir:6xTu4HjqF010zk3D@realm.bkeia.mongodb.net/test?retryWrites=true&w=majority"
client = AsyncIOMotorClient(MONGO_URI)
db = client.test
collection = db.Scarping_api  # ✅ Ensure this matches your MongoDB collection name


def bounding_box(lat: float, lng: float, radius_m: float):
    earth_radius = 6371000  # meters
    lat_rad = math.radians(lat)

    radius_lat = (radius_m / earth_radius) * (180 / math.pi)
    radius_lng = radius_lat / math.cos(lat_rad)

    min_lat = lat - radius_lat
    max_lat = lat + radius_lat
    min_lng = lng - radius_lng
    max_lng = lng + radius_lng

    return min_lat, max_lat, min_lng, max_lng


def haversine(lat1, lng1, lat2, lng2):
    R = 6371000  # Earth radius in meters
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    a = math.sin(d_phi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2) ** 2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))

    return R * c


@app.get("/", tags=["Root"])
async def root():
    """
    Welcome message for the Property Document API.
    """
    return {"message": "Welcome to the Property Document API!"}


@app.get("/documents/by-buyer", tags=["Documents"])
async def get_documents_by_buyer(name: str):
    """
    Find all documents where any buyer has the specified full name (case-insensitive).
    """
    documents = []
    cursor = collection.find({
        "buyers.name": {
            "$regex": f"^{name}$",
            "$options": "i"
        }
    })
    async for doc in cursor:
        doc["_id"] = str(doc["_id"])
        documents.append(doc)

    if not documents:
        raise HTTPException(status_code=404, detail="No documents found for the given buyer name")

    return documents


@app.get("/documents/by-place-id", tags=["Documents"])
async def get_documents_by_place_id(place_id: str):
    """
    Find all documents where location_data.place_id matches the specified place_id.
    Returns the count and matching documents.
    """
    documents = []
    cursor = collection.find({
        "location_data.place_id": place_id
    })

    async for doc in cursor:
        doc["_id"] = str(doc["_id"])
        documents.append(doc)

    if not documents:
        raise HTTPException(
            status_code=404,
            detail="No documents found for the given place_id. Ensure that location_data.place_id exists in your documents."
        )

    return {
        "count": len(documents),
        "documents": documents
    }


@app.get("/debug/sample", tags=["Debug"])
async def sample_document():
    """
    Return a sample document to help debug structure.
    """
    doc = await collection.find_one()
    if not doc:
        raise HTTPException(status_code=404, detail="No documents found in the collection")

    doc["_id"] = str(doc["_id"])
    return doc

def bounding_box(lat, lng, radius_m):
    earth_radius = 6371000  # meters
    lat_radians = math.radians(lat)
    dlat = (radius_m / earth_radius) * (180 / math.pi)
    dlng = dlat / math.cos(lat_radians)
    return lat - dlat, lat + dlat, lng - dlng, lng + dlng

def haversine(lat1, lon1, lat2, lon2):
    R = 6371000  # meters
    phi1, phi2 = map(math.radians, [lat1, lat2])
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lon2 - lon1)

    a = math.sin(d_phi/2)**2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda/2)**2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))

    return R * c

@app.get("/documents/by-location", tags=["Documents"])
async def get_documents_by_location(
    latitude: float = Query(..., description="Latitude of center point"),
    longitude: float = Query(..., description="Longitude of center point"),
    radius: float = Query(1000, description="Search radius in meters"),
    limit: int = Query(50, description="Max results to return"),
    offset: int = Query(0, description="Number of documents to skip")
):
    """
    Find documents within the radius of the given location.
    Results are sorted by distance (ascending).
    """
    min_lat, max_lat, min_lng, max_lng = bounding_box(latitude, longitude, radius)

    # Step 1: Filter by bounding box
    cursor = collection.find({
        "location_data.latitude": {"$gte": min_lat, "$lte": max_lat},
        "location_data.longitude": {"$gte": min_lng, "$lte": max_lng}
    })

    all_docs = []
    async for doc in cursor:
        loc = doc.get("location_data", {})
        lat2 = loc.get("latitude")
        lng2 = loc.get("longitude")
        if lat2 is None or lng2 is None:
            continue
        distance = haversine(latitude, longitude, lat2, lng2)
        if distance <= radius:
            doc["_id"] = str(doc["_id"])
            doc["distance_meters"] = round(distance, 2)
            all_docs.append(doc)

    # Step 2: Sort by distance
    all_docs.sort(key=lambda d: d["distance_meters"])

    # Step 3: Pagination
    paginated = all_docs[offset:offset + limit]

    if not paginated:
        raise HTTPException(status_code=404, detail="No documents found in the specified radius.")

    return {
        "count": len(all_docs),
        "limit": limit,
        "offset": offset,
        "documents": paginated
    }
    return {
        "count": len(results),
        "documents": results
    }
