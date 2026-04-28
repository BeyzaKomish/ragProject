import weaviate
from ollama import Client
from sentence_transformers import SentenceTransformer

# 🔴 PASTE COLAB URL HERE
COLAB_URL = "https://morphogenetic-unhabitable-pasty.ngrok-free.dev"

print("⏳ Loading Transformer Model ...")
embed_model = SentenceTransformer('sentence-transformers/paraphrase-multilingual-mpnet-base-v2')

client = weaviate.connect_to_custom(
    http_host="localhost",
    http_port=8090,
    http_secure=False,
    grpc_host="localhost",
    grpc_port=50051,
    grpc_secure=False,
)

remote_brain = Client(host=COLAB_URL)

def retrieve_context(query_text):
    print(f"  Text to Vector embedding : '{query_text}'")
    query_vector = embed_model.encode(query_text).tolist()
    
    collection = client.collections.get("Instructions_V3")
    
    # Retrieve top 3 matches
    response = collection.query.near_vector(
        near_vector=query_vector,
        limit=5,
        return_metadata=weaviate.classes.query.MetadataQuery(distance=True)
    )

    # DEBUG: Print exactly what Weaviate found
    if not response.objects:
        print("  Weaviate returned ZERO objects.")
        return ""
    
    print(f"   Found {len(response.objects)} matches.")
    for obj in response.objects:
        print(f"      - Distance: {obj.metadata.distance:.4f} | Content: {obj.properties['text'][:50]}...")

    return "\n\n".join([obj.properties['text'] for obj in response.objects])

def ask_loop():
    while True:
        q = input("\nQuery : ")
        if q == 'exit': break
        
        context = retrieve_context(q)
        if not context:
            print("No relevant info found.")
            continue
            
        print(" Asking Qwen 2.5 ...")
        try:
            ans = remote_brain.chat(
                model='qwen2.5:7b',
                messages=[
                    {'role': 'system', 'content': 'Sen bir asistansın. Verilen metne göre cevapla.'},
                    {'role': 'user', 'content': f"Metin:\n{context}\n\nSoru: {q}"}
                ]
            )
            print(f"\nAnswer to query :\n{ans['message']['content']}\n" + "-"*40)
        except Exception as e:
            print(f"Brain Error: {e}")

if __name__ == "__main__":
    try:
        ask_loop()
    finally:
        client.close()