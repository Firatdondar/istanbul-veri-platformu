-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma
-- Bu dosyayı siz dolduruyorsunuz. Çalıştırma, terminalde depo kökünden:
--   bash oturumlar/06/spark.sh -f spark/kopru_haftalik.sql
-- Dosya kendi başına çalışır: ikinci kez çalıştığında aynı tabloyu verir.

-- Adım 1. lake.gold.kopru_haftalik tablosu
-- Kaynak: lake.gold.kopru_saatlik. Her köprü, gün ve saat için bir satır. Kolonlar:
--   kopru, tarih, saat, ort_arac  kaynak tablodaki gibi
--   gecen_hafta                   aynı köprüde, 7 gün önce, aynı saatteki ort_arac
--   fark                          ort_arac - gecen_hafta, bir ondalıkla
-- 7 gün önceki satırı olmayan satırlar tabloya girmez.
CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT b.kopru, b.tarih, b.saat, b.ort_arac,
       g.ort_arac AS gecen_hafta,
       round(b.ort_arac - g.ort_arac, 1) AS fark
FROM lake.gold.kopru_saatlik b
JOIN lake.gold.kopru_saatlik g
  ON b.kopru = g.kopru
 AND b.saat = g.saat
 AND g.tarih = date_sub(b.tarih, 7);

-- Adım 2. Bakım ekibinin sorusu: gece 03.00'te trafiği haftadan haftaya en çok oynayan köprü
-- Her köprü için saat 3 satırlarında fark'ın mutlak değerinin ortalaması (abs), büyükten küçüğe.
SELECT kopru, round(avg(abs(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;

-- Performans notu. Her sorunun altındaki Cevap satırını doldurun; satırlar -- ile başlar.
-- 1. Spark Adım 1'deki join için hangi stratejiyi seçti? Planın hangi satırında gördünüz, neden bu stratejiyi seçti?
-- Cevap: Spark BroadcastHashJoin stratejisini seçti (EXPLAIN planı:
--   +- BroadcastHashJoin [kopru#6, saat#8, date_sub(tarih#7, 7)], [kopru#12, saat#14, tarih#13], Inner, BuildRight, false).
--   lake.gold.kopru_saatlik tablosu 40.083 satır ve 1 dosyada yalnızca 206,7 KB olduğu için broadcast eşiğinin çok altındadır;
--   Spark bu yüzden sağ tarafı BroadcastExchange ile yayınlayarak shuffle maliyetinden kaçındı.
-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Bu tabloya partition ekler miydiniz? Neden?
-- Cevap: lake.gold.kopru_haftalik 1 dosyadan oluşuyor (ortalama 260,6 KB). Bu tabloya partition eklemezdim;
--   37.226 satırlık küçük bir tabloyu bölmek çok sayıda küçük dosya (small files problemi) yaratır, metadata ve okuma maliyetini artırır.
-- 3. Adım 2'nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap: Gece 03.00'te ortalama mutlak oynaması en yüksek olan köprü Yavuz Sultan Selim Köprüsü'dür (13,1 araç).
--   Bakım ekibi geçen haftanın gece trafiğine en az bu köprüde güvenebilir (diğerleri: Haliç 7,2; 15 Temmuz Şehitler 6,0; FSM 5,5; Galata 4,5).
