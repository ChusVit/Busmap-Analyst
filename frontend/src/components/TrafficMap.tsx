import React, { useEffect, useRef } from 'react';
import maplibregl from 'maplibre-gl';
import {
  BusProbe,
  CONGESTION_COLORS,
  CONGESTION_LABELS,
  CongestionLevel,
  CorridorGeoJSON,
  HorizonType,
} from '../types/traffic';

interface TrafficMapProps {
  geojson: CorridorGeoJSON | null;
  buses: BusProbe[];
  horizon: HorizonType;
  showBuses: boolean;
  selectedCorridorId: string | null;
  flyToCoords: [number, number] | null;
  onSelectCorridor: (corridorId: string) => void;
}

// 100% free, no API key required vector basemap (Google Maps-like with HCMC street names & rivers)
const BASEMAP_STYLE = 'https://tiles.openfreemap.org/styles/liberty';

function enrichGeoJSONForHorizon(geojson: CorridorGeoJSON, horizon: HorizonType): any {
  return {
    type: 'FeatureCollection',
    features: geojson.features.map((f) => {
      const p = f.properties;
      const activeLevel: CongestionLevel =
        horizon === '15m'
          ? p.forecast_15m_level
          : horizon === '30m'
          ? p.forecast_30m_level
          : p.congestion_level;
      const activeSpeed =
        horizon === '15m'
          ? p.forecast_15m_speed
          : horizon === '30m'
          ? p.forecast_30m_speed
          : p.current_speed_kmh;

      return {
        ...f,
        properties: {
          ...p,
          display_color: CONGESTION_COLORS[activeLevel],
          display_level: activeLevel,
          display_speed: activeSpeed,
          display_opacity: p.confidence === 'low' ? 0.65 : 0.95,
          bus_routes_label: Array.isArray(p.bus_routes) ? p.bus_routes.join(', ') : String(p.bus_routes || ''),
        },
      };
    }),
  };
}

function busesToGeoJSON(buses: BusProbe[]): any {
  return {
    type: 'FeatureCollection',
    features: buses.map((b) => ({
      type: 'Feature',
      geometry: {
        type: 'Point',
        coordinates: [b.lng, b.lat],
      },
      properties: {
        vehicle_id: b.vehicle_id,
        route_no: b.route_no,
        speed_kmh: b.speed_kmh,
        is_dwell: b.is_dwell,
        color: b.is_dwell ? '#94a3b8' : '#38bdf8',
      },
    })),
  };
}

export const TrafficMap: React.FC<TrafficMapProps> = ({
  geojson,
  buses,
  horizon,
  showBuses,
  selectedCorridorId,
  flyToCoords,
  onSelectCorridor,
}) => {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const mapRef = useRef<maplibregl.Map | null>(null);
  const popupRef = useRef<maplibregl.Popup | null>(null);
  const mapLoadedRef = useRef(false);

  // Initialize MapLibre instance
  useEffect(() => {
    if (!containerRef.current || mapRef.current) return;

    const map = new maplibregl.Map({
      container: containerRef.current,
      style: BASEMAP_STYLE,
      center: [106.6952, 10.7828], // Ho Chi Minh City center
      zoom: 12.4,
      pitch: 25,
    });

    map.addControl(new maplibregl.NavigationControl({ showCompass: true }), 'bottom-right');

    const popup = new maplibregl.Popup({
      closeButton: false,
      closeOnClick: false,
      offset: 12,
    });
    popupRef.current = popup;

    map.on('load', () => {
      mapLoadedRef.current = true;

      map.addSource('corridors', {
        type: 'geojson',
        data: { type: 'FeatureCollection', features: [] },
      });

      // Dark outline casing so traffic colors pop clearly over the street map (Google Maps style)
      map.addLayer({
        id: 'corridors-glow',
        type: 'line',
        source: 'corridors',
        layout: { 'line-join': 'round', 'line-cap': 'round' },
        paint: {
          'line-color': '#0f172a',
          'line-width': 9.5,
          'line-opacity': 0.55,
        },
      });

      // Main colored road traffic line
      map.addLayer({
        id: 'corridors-line',
        type: 'line',
        source: 'corridors',
        layout: { 'line-join': 'round', 'line-cap': 'round' },
        paint: {
          'line-color': ['get', 'display_color'],
          'line-width': [
            'case',
            ['==', ['get', 'corridor_id'], selectedCorridorId || ''],
            8,
            5.5,
          ],
          'line-opacity': ['get', 'display_opacity'],
        },
      });

      // Bus probes source & layer
      map.addSource('bus-probes', {
        type: 'geojson',
        data: { type: 'FeatureCollection', features: [] },
      });

      map.addLayer({
        id: 'bus-probes-circle',
        type: 'circle',
        source: 'bus-probes',
        paint: {
          'circle-radius': 4.5,
          'circle-color': ['get', 'color'],
          'circle-stroke-width': 1.5,
          'circle-stroke-color': '#0f172a',
        },
      });

      // Interactive hover tooltip for road corridors (includes bus routes & forecast)
      map.on('mouseenter', 'corridors-line', () => {
        map.getCanvas().style.cursor = 'pointer';
      });
      map.on('mouseleave', 'corridors-line', () => {
        map.getCanvas().style.cursor = '';
        popup.remove();
      });
      map.on('mousemove', 'corridors-line', (e) => {
        // If cursor is directly over a bus probe dot, let the bus tooltip take priority
        const busHits = map.queryRenderedFeatures(e.point, { layers: ['bus-probes-circle'] });
        if (busHits.length > 0) return;

        const feat = e.features?.[0];
        if (!feat || !feat.properties) return;
        const p = feat.properties;
        const lvl = p.display_level as CongestionLevel;
        const badgeColor = CONGESTION_COLORS[lvl] || '#94a3b8';
        popup
          .setLngLat(e.lngLat)
          .setHTML(`
            <div style="min-width:245px">
              <div style="font-weight:700;font-size:13px;color:#0f172a;margin-bottom:2px">${p.name}</div>
              <div style="font-size:11px;color:#64748b;margin-bottom:6px">${p.district} • Dài ${p.length_km} km</div>
              <div style="display:inline-flex;align-items:center;gap:6px;padding:2px 8px;border-radius:99px;background:${badgeColor}18;margin-bottom:6px">
                <span style="width:8px;height:8px;border-radius:99px;background:${badgeColor};display:inline-block"></span>
                <span style="font-size:11px;font-weight:700;color:${badgeColor}">${CONGESTION_LABELS[lvl]}</span>
              </div>
              <div style="font-size:12px;color:#1e293b;margin-bottom:3px">
                Tốc độ: <b>${p.display_speed} km/h</b> <span style="color:#64748b">/ ${p.free_flow_speed} km/h chuẩn</span>
              </div>
              <div style="font-size:11px;color:#0f766e;margin-bottom:4px;font-weight:600">
                🚌 Tuyến buýt: ${p.bus_routes_label}
              </div>
              <div style="font-size:11px;color:#475569;margin-bottom:4px">
                Dự báo: <b>+15p: ${p.forecast_15m_speed} km/h</b> • <b>+30p: ${p.forecast_30m_speed} km/h</b>
              </div>
              <div style="font-size:10px;color:#64748b;border-top:1px solid #e2e8f0;padding-top:5px;margin-top:4px">
                ${p.active_bus_count} xe cảm biến đang đo • Click để xem biểu đồ chi tiết
              </div>
            </div>
          `)
          .addTo(map);
      });

      // Interactive hover tooltip for individual Bus Probes
      map.on('mouseenter', 'bus-probes-circle', () => {
        map.getCanvas().style.cursor = 'pointer';
      });
      map.on('mouseleave', 'bus-probes-circle', () => {
        map.getCanvas().style.cursor = '';
        popup.remove();
      });
      map.on('mousemove', 'bus-probes-circle', (e) => {
        const feat = e.features?.[0];
        if (!feat || !feat.properties) return;
        const b = feat.properties;
        const isDwell = b.is_dwell === true || b.is_dwell === 'true';
        const statusColor = isDwell ? '#64748b' : '#0d9488';
        const statusText = isDwell
          ? 'Đang dừng đón khách (Dwell-time đã lọc)'
          : 'Đang lưu thông (Probe hợp lệ)';
        popup
          .setLngLat(e.lngLat)
          .setHTML(`
            <div style="min-width:215px">
              <div style="font-weight:700;font-size:13px;color:#0f766e;margin-bottom:3px">
                🚌 Xe buýt Tuyến ${b.route_no} <span style="color:#64748b;font-weight:500">(${b.vehicle_id})</span>
              </div>
              <div style="font-size:12px;color:#0f172a;margin-bottom:4px">
                Tốc độ GPS: <b>${b.speed_kmh} km/h</b>
              </div>
              <div style="font-size:11px;color:${statusColor};font-weight:600">
                ● ${statusText}
              </div>
            </div>
          `)
          .addTo(map);
      });

      map.on('click', 'corridors-line', (e) => {
        const cid = e.features?.[0]?.properties?.corridor_id;
        if (cid) onSelectCorridor(cid);
      });
    });

    mapRef.current = map;
    return () => {
      map.remove();
      mapRef.current = null;
      mapLoadedRef.current = false;
    };
  }, []);

  // Update corridor GeoJSON & colors when data or horizon changes
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoadedRef.current || !geojson) return;

    const src = map.getSource('corridors') as maplibregl.GeoJSONSource | undefined;
    if (src) {
      src.setData(enrichGeoJSONForHorizon(geojson, horizon));
    }

    if (map.getLayer('corridors-line')) {
      map.setPaintProperty('corridors-line', 'line-width', [
        'case',
        ['==', ['get', 'corridor_id'], selectedCorridorId || ''],
        8.5,
        5.5,
      ]);
    }
  }, [geojson, horizon, selectedCorridorId]);

  // Update bus probe dots
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoadedRef.current) return;
    const src = map.getSource('bus-probes') as maplibregl.GeoJSONSource | undefined;
    if (src) {
      src.setData(busesToGeoJSON(showBuses ? buses : []));
    }
  }, [buses, showBuses]);

  // Fly to searched corridor
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !flyToCoords) return;
    map.flyTo({ center: flyToCoords, zoom: 14.2, speed: 1.4 });
  }, [flyToCoords]);

  return <div ref={containerRef} className="w-full h-full" />;
};
