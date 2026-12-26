# Durmuş bir workflow'u kaldığı yerden devam ettirme

Bu rehber, FlowGraph'ı ilk kez kullanan biri için: workflow çalışırken bir node
durduğunda (örneğin token limiti doldu, API anahtarı yetkisiz çıktı, model
bulunamadı) ne yapacağınızı adım adım anlatır. Teknik terim bilmenize gerek yok.

## Önce bilin: işiniz kaybolmadı

- Workflow bir **run** olarak kaydedilir. Bir node durursa run silinmez;
  durum `blocked` (bekliyor) olur.
- Daha önce tamamlanmış node'lar **tekrar çalışmaz**. Devam ettiğinizde sadece
  duran node, yeni bir denemeyle tekrar çalışır.
- Duran node'un o ana kadar yaptığı dosya değişiklikleri **silinmez**; yeni
  deneme, çalışma alanındaki hâliyle dosyaları görür ve oradan devam eder.

Yani yapmanız gereken sadece üç şey: **1)** sorunu düzelt, **2)** devam et,
**3)** sonucu izle.

## Adım 1: Durumu görün

Workflow panelinde run'ın durumunu ve hangi node'da durduğunu görürsünüz.
Panel, duran node'un yanında bir hata açıklaması gösterir (örneğin token limiti
veya API anahtarı hatası). Hangi node'un durduğunu not edin; düzeltme yaparken
o node'un agent'ını bilmeniz gerekir.

## Adım 2: Modeli (veya API anahtarını) düzeltin

Düzeltmeyi **agent dosyasında** yapın, sohbet ekranından elle model
değiştirmeyin:

1. Duran node'un agent dosyasını açın: `.opencode/agents/<agent-adı>.md`
2. Dosyanın başındaki `model:` satırını, çalışır durumda olduğunu bildiğiniz
   bir modelle değiştirin. Örneğin:

   ```md
   ---
   description: ...
   mode: primary
   model: <provider>/<model-adı>
   ---
   ```

3. API anahtarı sorunuyduysa anahtarı yenileyin/değiştirin (kendi
   sağlayıcınızın panelinden). Model satırı doğru anahtarla çalışan bir modele
   işaret etmeli.

> **Neden agent dosyası?** Retry anında FlowGraph, session'ın modelini agent
> tanımındaki modele (yoksa genel ayardaki modele) ayarlar. Sohbet ekranından
> elle değiştirdiğiniz model, retry sırasında geri alınır — bu yüzden
> kalıcı düzeltme agent dosyasındadır. Genel model kullanıyorsanız
> `opencode.json` (veya `opencode.jsonc`) içindeki `model` alanını düzeltmeniz
> yeterlidir.

### OpenCode içinden model düzeltme

OpenCode'dan çıkmadan, agent dosyasını bir sohbetle düzenletebilirsiniz:

1. Workflow'un session'ından **ayrı**, yeni bir normal sohbet açın.
2. Sohbete yazın: "`.opencode/agents/<agent-adı>.md` dosyasındaki `model:`
   satırını `<provider>/<model-adı>` olarak değiştir."
3. Agent dosyayı düzenler. Workflow'un kendi session'ında bu mesajı
   yazmayın: o session workflow'a aittir, orada yapacağınız değişiklik
   retry'ın temiz başlangıcını bozar (retry yine de çalışır ama sohbet
   geçmişi daha kalabalık olur).
4. Sohbet ekranından elle model değiştirme (model seçim ekranı) tek başına
   yeterli değildir: retry anında FlowGraph modeli agent dosyasından
   ayarlar. O yüzden kalıcı düzeltme yukarıdaki dosya düzenlemesidir.

## Adım 3: Kaldığı yerden devam edin

OpenCode içinde devam etme, kullandığınız arayüze göre şöyledir:

- **TUI:** `/flowgraph` yazıp paneli açın, run'ı seçin, **`u`** tuşuna basın
  ("resume / retry ambiguous steps"). Onay penceresi çıkarsa **Retry**'ı
  seçin. (`p` tuşu da pause/resume içindir; `c` iptal eder.)
- **Desktop:** Komut paletinden **Workflow**'u açıp run'ınızı seçin,
  paneldeki **Resume** butonuna basın, onay penceresinde **Retry** deyin.

Onay penceresi ("Retry ambiguous workflow steps?"), duran adımın bir kısmı
zaten yapılmış olabileceği için "tekrar çalıştırırsak aynı işi ikinci kez
yapabilir" diye sorar; sorunun kaynağını düzelttiyseniz onaylayın.

Devam etme anında şunlar olur:

- Duran node, aynı iş istemiyle **yeniden çalıştırılır** (yeni deneme).
- Başarısız denemenin hata mesajları konuşma geçmişinden temizlenir; eski
  denemenin dosya değişiklikleri çalışma alanında kalır.
- Önceki node'lar tekrar çalışmaz; sonuçlar korunur.

### Devam etmek istemiyorsanız

Run'ı silmek isterseniz `blocked` run'ı ayrıca iptal etmenize gerek yoktur:
panelde **Delete** butonuna basın (TUI'da **`d`** tuşu). Run önce iptal
edilir, sonra kaydı kalıcı olarak silinir. Onay penceresinde bu açıkça
söylenir. Native session'daki konuşma geçmişine dokunulmaz.

### Terminal kullananlar

Bağımsız CLI ile çalıştırdıysanız aynı işlem komutla yapılır:

```bash
flowgraph resume <run-id> --confirm-retry
```

`<run-id>` yerine panelde/çıktıda görünen run kimliğini yazın.

## Yine de başlamazsa

- **Bekleyen bir izin var mı?** Panelde izin isteyen bir adım görünüyorsa önce
  onu onaylayın/reddedin, sonra Resume'a tekrar basın. İzin bekleyen run,
  sorun düzeltilmiş olsa bile kendi kendine devam etmez.
- **Session hâlâ çalışıyor görünüyorsa** biraz bekleyin. Eski denemenin
  tamamen durduğu kesinleşmeden yeni deneme başlatılmaz; bu bir güvenlik
  önlemidir, hata değildir.
- **Run `failed` (bitmiş) durumundaysa** kaldığı yerden devam edilemez; yeni
  bir run başlatmanız gerekir. Bu, sorunun model/API ile düzeltilemeyen bir
  hata olması (veya workflow'un `fail` ile bilinçli bitmesi) durumunda olur.

## Örnek senaryo

1. `developer` node'u çalışırken token limiti dolar, run `blocked` olur.
2. Agent dosyasındaki `model:` satırını limit sorunu olmayan bir modelle
   değiştirirsiniz (veya yeni API anahtarını ayarlarsınız).
3. Panelden **Resume → Retry** dersiniz.
4. `developer` node'u aynı işle yeniden çalışır; o ana kadarki dosya
   değişiklikleri durmaktadır, tamamlanmış önceki node'lar tekrar koşmaz.
