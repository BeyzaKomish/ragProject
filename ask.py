import weaviate
import torch
from transformers import AutoModelForCausalLM, AutoTokenizer
import os
from dotenv import load_dotenv

load_dotenv()  # Load environment variables from .env file

COLLECTION_NAME = "Instructions"
MODEL_NAME = "distilgpt2"

def load_local_model(model_name):
    # downloads and loads the model and tokenizer from local disk
    print(f"Loading tokenizer for: {model_name}")
    tokenizer = AutoTokenizer.from_pretrained(model_name)
    print("✅ Tokenizer loaded successfully!")

    print(f"Loading model for: {model_name}")
    model = AutoModelForCausalLM.from_pretrained(model_name, device_map="cpu")
    print("✅ Model loaded successfully!")

    return tokenizer, model
    

def connect_to_weaviate():
   
   try: 
      client = weaviate.connect_to_local()
      collection  = client.collections.get("Instructions")
      print("Connected to Weaviate and accessed 'Instructions' collection.")
      return client, collection
   except Exception as e:
        print(f"Error connecting to Weaviate: {e}")
        exit()

client , instructions_collection = connect_to_weaviate()

def retrieve_context(query_text , collection):

    response = collection.query.near_text( #converts query text to vectors and searches for the chunk in database with the most similarities
        query = query_text,
        limit = 1
    )

    context ="\n\n---\n\n".join([item.properties['content'] for item in response.objects])# combines the 3 seperate chunks into one string with --- in between
    return context

def generate_response(query_text, context , tokenizer , model):

    prompt = (
    f"Based *only* on the following context, please answer the question.\n\n"
    f"Context:\n{context}\n\n"
    f"Question: {query_text}\n"
    f"Answer:"
    )

    inputs = tokenizer(prompt, return_tensors="pt")
    outputs = model.generate(**inputs, max_new_tokens=250)
    response = tokenizer.decode(outputs[0], skip_special_tokens=True)

    return response
    
def main():
    client = None
    try:

        tokenizer , model = load_local_model(MODEL_NAME)

        client , instructions_collection = connect_to_weaviate()

        question = "UMDE yönergesinin anlatmak istediği nedir?"

        print(f"Searching for context related to : {question}")

        retrieved_context = retrieve_context(question, instructions_collection)

        print("Generating response based on retrieved context...")
        answer = generate_response(question, retrieved_context ,tokenizer ,model) 

        print("\n---ANSWER---")
        print(answer)
        print("\n---CONTEXT USED---")
        print(retrieved_context)

    except Exception as e:
        print(f"An error occurred: {e}")
    
    finally:
    # Always close the connection when you're done
    # INFERENCE
        if client:
            client.close()
            print("\n🔌 Connection closed.")

if __name__ == "__main__":
    main()

   