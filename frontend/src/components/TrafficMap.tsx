import React, { useEffect, useRef, useState } from 'react';
import maplibregl from 'maplibre-gl';
import {
  CONGESTION_LABELS,
  CongestionLevel,
  GridCellFeatureProperties,
  GridGeoJSON,
} from '../types/traffic';

interface TrafficMapProps {
  geojson: GridGeoJSON | null;
  paradePolygon?: Array<[number, number]>;
  showParadePolygon?: boolean;
  heightClass?: string;
  onSelectCell?: (props: GridCellFeatureProperties) => void;
}

const BASEMAP_STYLE = 'https://tiles.openfreemap.org/styles/liberty';
const DEFAULT_CENTER_LNG = 106.6952;
const DEFAULT_CENTER_LAT = 10.7828;
const DEFAULT_ZOOM = 12.2;
const EMPTY_FC = { type: 'FeatureCollection' as const, features: [] };

export const TrafficMap: React.FC<TrafficMapProps> = ({
  geojson,
  paradePolygon,
  showParadePolygon = true,
  heightClass = 'w-full h-full',
  onSelectCell,
}) => {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const mapRef = useRef<maplibregl.Map | null>(null);
  const popupRef = useRef<maplibregl.Popup | null>(null);
  const onSelectRef = useRef(onSelectCell);
  onSelectRef.current = onSelectCell;
  const geojsonRef = useRef(geojson);
  geojsonRef.current = geojson;
  const paradeRef = useRef(paradePolygon);
  paradeRef.current = paradePolygon;
  const [mapLoaded, setMapLoaded] = useState(false);

  useEffect(() => {
    if (!containerRef.current || mapRef.current) return;

    const map = new maplibregl.Map({
      container: containerRef.current,
      style: BASEMAP_STYLE,
      center: [DEFAULT_CENTER_LNG, DEFAULT_CENTER_LAT],
      zoom: DEFAULT_ZOOM,
    });

    map.addControl(new maplibregl.NavigationControl({ showCompass: true }), 'bottom-right');

    const popup = new maplibregl.Popup({
      closeButton: false,
      closeOnClick: false,
      offset: 10,
    });
    popupRef.current = popup;

    map.on('load', () => {
      map.addSource('traffic-cells', {
        type: 'geojson',
        data: (geojsonRef.current as any) || EMPTY_FC,
      });

      map.addLayer({
        id: 'traffic-cells-fill',
        type: 'fill',
        source: 'traffic-cells',
        paint: {
          'fill-color': ['get', 'display_color'],
          'fill-opacity': ['get', 'display_opacity'],
        },
      });

      map.addLayer({
        id: 'traffic-cells-outline',
        type: 'line',
        source: 'traffic-cells',
        paint: {
          'line-color': '#0f172a',
          'line-width': 0.5,
          'line-opacity': 0.25,
        },
      });

      map.addSource('parade-zone', {
        type: 'geojson',
        data: EMPTY_FC,
      });

      map.addLayer({
        id: 'parade-zone-outline',
        type: 'line',
        source: 'parade-zone',
        paint: {
          'line-color': '#7c3aed',
          'line-width': 2.2,
          'line-dasharray': [3, 2],
        },
      });

      map.on('mousemove', 'traffic-cells-fill', (e) => {
        map.getCanvas().style.cursor = 'pointer';
        const feat = e.features?.[0];
        if (!feat || !feat.properties) return;
        const p = feat.properties as Record<string, any>;
        const lvl = String(p.level || 'moderate') as CongestionLevel;
        const lvlLabel = CONGESTION_LABELS[lvl] || lvl;
        const extra = p.extra_metric
          ? `<div style="margin-top:3px;font-weight:600;color:#b91c1c">${p.extra_metric}</div>`
          : '';
        const html = `
          <div style="font-family:system-ui,sans-serif;font-size:12px;line-height:1.4;min-width:190px">
            <div style="font-weight:700;color:#0f172a">${p.label || p.cell_id}</div>
            <div style="font-size:10px;color:#64748b;margin-bottom:4px">${p.cell_id}</div>
            <div><b>${Number(p.speed_kmh).toFixed(1)} km/h</b> / v_ff ${Number(p.v_ff_kmh).toFixed(1)} km/h (r=${Number(p.r_value).toFixed(2)})</div>
            <div>Mức: <b>${lvlLabel}</b> · Tin cậy: <b>${p.confidence}</b></div>
            <div>Xe: <b>${p.n_buses}</b> · Pings: <b>${p.n_pings}</b></div>
            ${p.window_start ? `<div style="font-size:10px;color:#475569;margin-top:2px">${p.window_start}</div>` : ''}
            ${extra}
          </div>
        `;
        popup.setLngLat(e.lngLat).setHTML(html).addTo(map);
      });

      map.on('mouseleave', 'traffic-cells-fill', () => {
        map.getCanvas().style.cursor = '';
        popup.remove();
      });

      map.on('click', 'traffic-cells-fill', (e) => {
        const feat = e.features?.[0];
        if (!feat || !feat.properties || !onSelectRef.current) return;
        onSelectRef.current(feat.properties as unknown as GridCellFeatureProperties);
      });

      setMapLoaded(true);
    });

    mapRef.current = map;
    return () => {
      popup.remove();
      map.remove();
      mapRef.current = null;
      setMapLoaded(false);
    };
  }, []);

  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded) return;
    const src = map.getSource('traffic-cells') as maplibregl.GeoJSONSource | undefined;
    if (src) {
      src.setData((geojson as any) || EMPTY_FC);
      map.triggerRepaint();
    }
  }, [geojson, mapLoaded]);

  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded) return;
    const src = map.getSource('parade-zone') as maplibregl.GeoJSONSource | undefined;
    if (!src) return;
    if (showParadePolygon && paradePolygon && paradePolygon.length >= 3) {
      const ring = paradePolygon.map(([lng, lat]) => [lng, lat]);
      const first = ring[0];
      const last = ring[ring.length - 1];
      if (first[0] !== last[0] || first[1] !== last[1]) {
        ring.push(first);
      }
      src.setData({
        type: 'FeatureCollection',
        features: [
          {
            type: 'Feature',
            geometry: { type: 'Polygon', coordinates: [ring] },
            properties: {},
          },
        ],
      } as any);
    } else {
      src.setData(EMPTY_FC as any);
    }
  }, [paradePolygon, showParadePolygon, mapLoaded]);

  return <div ref={containerRef} className={heightClass} />;
};
