# -*- coding: utf-8 -*-
"""PANO — Şablon 1 · Z9 (Adım 12): Kibana'da Data View + 4 Lens görseli + bir Dashboard kurar (elle tıklamadan,
tekrarlanabilir). Önce: araclar/es_log.py (web-loglari indeksini doldurur).

  docker compose --profile pano up -d
  docker compose exec araclar python araclar/kibana_pano.py
  → http://localhost:5601/app/dashboards#/view/bsm461-pano

Görseller (rapor Bölüm 9.2):
  P1  Saat başına istek (çizgi)                 → T1: günün saatine göre trafik
  P2  Saat başına 5xx (sütun, KQL durum >= 500)  → A1'in geçmişteki karşılığı: hata patlamaları nerede?
  P3  Yol başına ortalama yanıt süresi           → A2'nin günlük karşılığı: en yavaş yollar
  P4  En çok istek yapan 10 IP (ip_takma)        → T2: trafiği kim üretiyor? (ham IP yok, KVKK)
"""
import json
import sys
import urllib.request

sys.path.insert(0, "/kit/araclar")
KIBANA = "http://kibana:5601"
DV = "web-loglari-dv"


def istek(yol, govde=None, yontem="POST"):
    r = urllib.request.Request(KIBANA + yol, method=yontem,
                               data=None if govde is None else json.dumps(govde).encode("utf-8"),
                               headers={"kbn-xsrf": "true", "Content-Type": "application/json"})
    with urllib.request.urlopen(r, timeout=60) as y:
        return json.loads(y.read() or b"{}")


def tarih_kolonu():
    return {"label": "Saat (Türkiye, tarayıcı saati)", "customLabel": True, "dataType": "date", "operationType": "date_histogram",
            "sourceField": "olay_zamani", "isBucketed": True, "scale": "interval",
            "params": {"interval": "1h", "includeEmptyRows": True, "dropPartials": False}}


def sayi_kolonu(etiket):
    return {"label": etiket, "customLabel": True, "dataType": "number", "operationType": "count",
            "isBucketed": False, "scale": "ratio", "sourceField": "___records___", "params": {"emptyAsNull": True}}


def terim_kolonu(alan, etiket, adet):
    return {"label": etiket, "customLabel": True, "dataType": "string", "operationType": "terms", "sourceField": alan,
            "isBucketed": True, "scale": "ordinal",
            "params": {"size": adet, "orderBy": {"type": "column", "columnId": "c2"}, "orderDirection": "desc",
                       "otherBucket": False, "missingBucket": False, "parentFormat": {"id": "terms"}}}


def lens(kimlik, baslik, seri, c1, c2, kql=""):
    durum = {
        "visualization": {"legend": {"isVisible": False, "position": "right"}, "valueLabels": "hide",
                          "preferredSeriesType": seri,
                          "layers": [{"layerId": "l1", "accessors": ["c2"], "position": "top", "seriesType": seri,
                                      "showGridlines": False, "layerType": "data", "xAccessor": "c1"}]},
        "query": {"query": kql, "language": "kuery"}, "filters": [],
        "datasourceStates": {"formBased": {"layers": {"l1": {"columns": {"c1": c1, "c2": c2},
                                                             "columnOrder": ["c1", "c2"], "incompleteColumns": {}}}}},
        "internalReferences": [], "adHocDataViews": {}}
    return {"type": "lens", "id": kimlik,
            "attributes": {"title": baslik, "description": "", "visualizationType": "lnsXY", "state": durum},
            "references": [{"type": "index-pattern", "id": DV, "name": "indexpattern-datasource-layer-l1"}]}


def main():
    nesneler = [{"type": "index-pattern", "id": DV,
                 "attributes": {"title": "web-loglari", "name": "web-loglari", "timeFieldName": "olay_zamani"}}]
    gorseller = [
        lens("bsm461-p1", "P1 · Saat başına istek", "line", tarih_kolonu(), sayi_kolonu("İstek")),
        lens("bsm461-p2", "P2 · Saat başına 5xx", "bar", tarih_kolonu(), sayi_kolonu("5xx yanıt"), "durum >= 500"),
        lens("bsm461-p3", "P3 · Yol başına ortalama yanıt süresi (ms)", "bar_horizontal",
             terim_kolonu("yol_kalip", "Yol kalıbı", 13),
             {"label": "Ortalama süre (ms)", "customLabel": True, "dataType": "number", "operationType": "average",
              "sourceField": "sure_ms", "isBucketed": False, "scale": "ratio", "params": {"emptyAsNull": True}}),
        lens("bsm461-p4", "P4 · En çok istek yapan 10 IP (ip_takma, KVKK)", "bar_horizontal",
             terim_kolonu("ip_takma", "IP takma adı", 10), sayi_kolonu("İstek")),
    ]
    nesneler += gorseller
    paneller, refs = [], []
    for i, g in enumerate(gorseller):
        p = f"p{i + 1}"
        paneller.append({"type": "lens", "panelIndex": p, "panelRefName": f"panel_{p}", "embeddableConfig": {},
                         "gridData": {"x": 24 * (i % 2), "y": 15 * (i // 2), "w": 24, "h": 15, "i": p}})
        refs.append({"name": f"{p}:panel_{p}", "type": "lens", "id": g["id"]})
    gun = istek("/api/console/proxy?path=web-loglari/_search&method=POST",
                {"size": 0, "aggs": {"en_kucuk": {"min": {"field": "olay_zamani"}},
                                     "en_buyuk": {"max": {"field": "olay_zamani"}}}})
    bas = gun["aggregations"]["en_kucuk"]["value_as_string"]
    bit = gun["aggregations"]["en_buyuk"]["value_as_string"]
    nesneler.append({"type": "dashboard", "id": "bsm461-pano", "references": refs, "attributes": {
        "title": "BSM461 · Web logları (G231210035)", "description": "Aşama 4 · Z9 panosu",
        "panelsJSON": json.dumps(paneller), "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
        "timeRestore": True, "timeFrom": bas, "timeTo": bit, "refreshInterval": {"pause": True, "value": 0},
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"},
                                                                  "filter": []})}}})
    sonuc = istek("/api/saved_objects/_bulk_create?overwrite=true", nesneler)
    for n in sonuc.get("saved_objects", []):
        print(f"  {n['type']:<14} {n['id']:<16} {'HATA: ' + str(n['error']) if 'error' in n else 'tamam'}")
    print(f"Pano: http://localhost:5601/app/dashboards#/view/bsm461-pano  (zaman: {bas} → {bit})")


if __name__ == "__main__":
    main()
