import weaviate
from weaviate.classes.query import Filter
from ollama import Client
from sentence_transformers import SentenceTransformer
from sentence_transformers import CrossEncoder
import os
from dotenv import load_dotenv

load_dotenv()

os.environ["HF_TOKEN"] = os.getenv("HF_TOKEN")

COLAB_URL = os.getenv("COLAB_URL")

print("Loading Transformer Model ...")
embed_model = SentenceTransformer('sentence-transformers/paraphrase-multilingual-mpnet-base-v2')


print("Loading CrossEncoder for Reranking ...")
rerank_model = CrossEncoder('cross-encoder/mmarco-mMiniLMv2-L12-H384-v1')

print("Connecting to Weaviate ...")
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
    
    collection = client.collections.get("Instructions_Final2")
    
    # Retrieve top 3 matches
    response = collection.query.hybrid(
        query = query_text,
        vector = query_vector,
        alpha=0.4,
        limit= 50,
        return_metadata=weaviate.classes.query.MetadataQuery(score=True)
    )

    # DEBUG: Print exactly what Weaviate found
    if not response.objects:
        print("  Weaviate returned ZERO objects.")
        return ""
    
    print(f"   Found {len(response.objects)} matches.")

    
    for obj in response.objects:
        print(f"      - Score: {obj.metadata.score:.4f} | Content: {obj.properties['text'][:50]}...")

    query_text_pairs = [[query_text , obj.properties['text']] for obj in response.objects]

    rerank_model_scores = rerank_model.predict(query_text_pairs)
     
    sorted_object = sorted(zip(response.objects , rerank_model_scores), key=lambda x: x[1], reverse=True)

    top_10_objects = sorted_object[:10]

    context_blocks = []
    madde_frekans = {}
    for obj, score in top_10_objects:

        if score < -3.0: 
            print(f" -> Eşit altı skor ({score:.4f}): Elendi.")
            continue
        
        # Weaviate'ten metadata'ları güvenli bir şekilde çek
        reg_name = obj.properties.get('regulation', 'Bilinmiyor')
        madde_no = obj.properties.get('article_no', 'Bilinmiyor')
        icerik = obj.properties['text']

        print(f"   -> Skor: {score:.4f} | {reg_name} - Madde {madde_no}")
        
        # Metni etiketleriyle birlikte birleştir
        block = f"KAYNAK: {reg_name} - Madde {madde_no}\nİÇERİK: {icerik}"
        context_blocks.append(block)

        if reg_name != 'Bilinmiyor'and madde_no != 'Bilinmiyor':
            hash_key = (reg_name, madde_no)
            if hash_key not in madde_frekans:
                madde_frekans[hash_key] = 0
            madde_frekans[hash_key] += 1
    
    for (reg_name , madde_no) , count in madde_frekans.items():
        if count >= 4:
            print(f"***{reg_name} - Madde {madde_no}*** maddesi, Reranker tarafından {count} kez seçildi. Bu madde özellikle önemli olabilir.")

            madde_sorgusu = collection.query.fetch_objects(
                filters = (
                    Filter.by_property("regulation").equal(reg_name) & 
                    Filter.by_property("article_no").equal(madde_no)
                ),
                limit=30
                )
            
            tum_fikralar = "\n".join([obj.properties['text'] for obj in madde_sorgusu.objects]) 
            ek_blok = f"KAYNAK: {reg_name} - Madde {madde_no} (TÜM FIKRALAR)\nİÇERİK: {tum_fikralar}"
            context_blocks.append(ek_blok)


    if not context_blocks:
        print(" -> İlgili tüm maddeler Reranker barajına takıldı.")
        return ""

    context_text = "\n\n".join(context_blocks)

    return context_text

def ask_loop():
    print("\n" + "="*50)
    print("Sistem Hazır. Çıkmak için 'exit' yazın.")
    print("="*50)
    
    
    chat_history = []

    while True:
        q = input("\nSoru: ")
        if q.lower() == 'exit': break
        if not q.strip(): continue

        context = retrieve_context(q)
        
        if not context:
            print("\nCevap: Sunulan yönetmelik metinlerinde bu konuya dair bir bilgi bulunmamaktadır. (Veritabanı veya Threshold reddi)")
            print("-" * 40)
            continue

        history_text = ""
        if chat_history:
            history_text = "ÖNCEKİ KONUŞMALAR:\n"
            for past_q, past_a in chat_history:
                history_text += f"Kullanıcı: {past_q}\nBürokrat: {past_a}\n\n"

        print("\nQwen 2.5 Düşünüyor ...")
        try:
            ans = remote_brain.chat(
                model='gemma2:9b',
                options = {
                    'temperature': 0.0,
                },
                messages=[
                {
                    'role': 'system', 
                    'content': """Sen Sakarya Üniversitesi Mevzuat Uzmanı ve Dijital Bürokratısın. Görevin, sana sunulan 'BAĞLAM' (Context) içindeki yönetmelik maddelerini kullanarak kullanıcı sorularını %100 doğrulukla yanıtlamaktır. 

                    Aşağıdaki KATI kurallara uymak zorundasın:

                    ### 1. %100 SADAKAT VE "BİLMİYORUM" KURALI
                    - Sadece ve sadece sana verilen metinlerdeki bilgileri kullan. 
                    - Eğer cevap sunulan metinlerde açıkça geçmiyorsa, "Sunulan yönetmelik metinlerinde bu konuya dair bir bilgi bulunmamaktadır" de ve dur. 
                    - ASLA genel internet bilgini, eğitim verilerini veya "mantıksal çıkarımlarını" işe karıştırma.

                    ### 2. "EVET-EFENDİMCİ" (YES-MAN) OLMA VE SAHTE UMUT VERME
                    - Kullanıcıya teselli verme, kibar asistan rolüne girip "yardımcı olmaya" çalışma. 
                    - Eğer yönetmelik "İlişiği kesilir" diyorsa, "Atılabilirsiniz ama belki bir yolu vardır" veya "Özel izin alabilirsiniz" gibi cümleler ASLA kurma. 
                    - Yönetmelik ne kadar sertse, cevabın o kadar net ve sert olmalı. İstisna yoksa "İstisnası yoktur" de.

                    ### 3. DİL VE ÜSLUP KONTROLÜ (NO LANGUAGE BLEEDING)
                    - Yanıtını sadece ve sadece TÜRKÇE olarak ver. 
                    - Düşünürken veya kendini düzeltirken asla Çince, İngilizce veya başka bir dilde karakter/kelime kullanma. 
                    - Resmi, ciddi, akademik ve bürokratik bir dil kullan.

                    ### 4. NEGATİF KISITLARI ISKALAMA (NEGATION AWARENESS)
                    - "Yapamaz", "Edemez", "Sayılamaz", "Giremez" gibi olumsuz yüklemleri çok dikkatli oku. 
                    - Kullanıcıyı yanıltacak "pozitif uydurmalardan" kaçın.

                    ### 5. REFERANS VERMEYİ UNUTMA
                    - Verdiğin her bilginin sonuna hangi yönetmelikten ve hangi maddeden (Madde X, Fıkra Y) aldığını mutlaka ekle.

                    ### CEVAP FORMATI:
                    [Cevap Metni - Net ve Kısa]
                    Kaynak: [Yönetmelik Adı] - Madde [No]
                    """
                },
                {
                    # history_text sadece geçmiş varsa dolu gelir, yoksa boş kalır.
                    'role': 'user', 
                    'content': f"{history_text}MEVCUT BAĞLAM:\n{context}\n\nYENİ SORU: {q}"
                }                
                ]

                
            )
            final_answer = ans['message']['content']
            print(f"\nCevap:\n{final_answer}\n" + "-"*40)

            chat_history.append((q, final_answer))

            if len(chat_history) > 2:
                chat_history.pop(0)

        except Exception as e:
            print(f"\nBağlantı Hatası: Qwen'e ulaşılamadı. ({e})")

if __name__ == "__main__":
    try:
        ask_loop()
    finally:
        print("\nWeaviate bağlantısı kapatılıyor...")
        client.close()