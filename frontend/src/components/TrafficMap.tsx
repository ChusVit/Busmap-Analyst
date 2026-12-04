import React, { useEffect, useRef, useState } from 'react';
import maplibregl from 'maplibre-gl';
import {
  CONGESTION_LABELS,
  CongestionLevel,
  DisplayMode,
  GridCellFeatureProperties,
  GridGeoJSON,
  StyledRouteNetworkGeoJSON,
} from '../types/traffic';

interface TrafficMapProps {
  geojson: GridGeoJSON | null;
  routeNetworkGeoJSON?: StyledRouteNetworkGeoJSON | null;
  routeArrowsGeoJSON?: { type: 'FeatureCollection'; features: any[] } | null;
  actionPointsGeoJSON?: { type: 'FeatureCollection'; features: any[] } | null;
  highlightGeoJSON?: { type: 'FeatureCollection'; features: any[] } | null;
  displayMode?: DisplayMode;
  paradePolygon?: Array<[number, number]>;
  showParadePolygon?: boolean;
  fitBoundsTarget?: [number, number, number, number] | null;
  flyToTarget?: { center: [number, number]; zoom?: number; ts: number } | null;
  heightClass?: string;
  onSelectCell?: (props: GridCellFeatureProperties) => void;
}

function createDirectionArrowImage(): ImageData {
  const size = 28;
  const canvas = document.createElement('canvas');
  canvas.width = size;
  canvas.height = size;
  const ctx = canvas.getContext('2d')!;
  ctx.clearRect(0, 0, size, size);

  // Upward-pointing sleek chevron/arrow (bearing = 0° points North)
  ctx.beginPath();
  ctx.moveTo(14, 3);
  ctx.lineTo(23, 21);
  ctx.lineTo(14, 16.5);
  ctx.lineTo(5, 21);
  ctx.closePath();

  ctx.lineWidth = 3.2;
  ctx.strokeStyle = '#ffffff';
  ctx.lineJoin = 'round';
  ctx.stroke();

  ctx.fillStyle = '#0f172a';
  ctx.fill();
  return ctx.getImageData(0, 0, size, size);
}

const BASEMAP_STYLE = 'https://tiles.openfreemap.org/styles/liberty';
const DEFAULT_CENTER_LNG = 106.6952;
const DEFAULT_CENTER_LAT = 10.7828;
const DEFAULT_ZOOM = 12.2;
const EMPTY_FC = { type: 'FeatureCollection' as const, features: [] };

export const TrafficMap: React.FC<TrafficMapProps> = ({
  geojson,
  routeNetworkGeoJSON = null,
  routeArrowsGeoJSON = null,
  actionPointsGeoJSON = null,
  highlightGeoJSON = null,
  displayMode = 'cells',
  paradePolygon,
  showParadePolygon = true,
  fitBoundsTarget = null,
  flyToTarget = null,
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
  const routeNetRef = useRef(routeNetworkGeoJSON);
  routeNetRef.current = routeNetworkGeoJSON;
  const routeArrowsRef = useRef(routeArrowsGeoJSON);
  routeArrowsRef.current = routeArrowsGeoJSON;
  const actionPointsRef = useRef(actionPointsGeoJSON);
  actionPointsRef.current = actionPointsGeoJSON;
  const highlightRef = useRef(highlightGeoJSON);
  highlightRef.current = highlightGeoJSON;
  const displayModeRef = useRef(displayMode);
  displayModeRef.current = displayMode;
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
      // 1. 275m Grid Cells Layer
      map.addSource('traffic-cells', {
        type: 'geojson',
        data: (geojsonRef.current as any) || EMPTY_FC,
      });

      map.addLayer({
        id: 'traffic-cells-fill',
        type: 'fill',
        source: 'traffic-cells',
        layout: {
          'fill-sort-key': ['get', 'sort_key'],
          visibility: displayModeRef.current === 'cells' ? 'visible' : 'none',
        },
        paint: {
          'fill-color': ['get', 'display_color'],
          'fill-opacity': ['get', 'display_opacity'],
        },
      });

      // 2. Route Network Continuous Line Layer (S11.2)
      map.addSource('route-network', {
        type: 'geojson',
        data: (routeNetRef.current as any) || EMPTY_FC,
      });

      // Crisp white halo casing under the selected route so it pops out unmistakably
      map.addLayer({
        id: 'route-network-selected-casing',
        type: 'line',
        source: 'route-network',
        filter: ['==', ['get', 'is_selected'], 1],
        layout: {
          'line-cap': 'round',
          'line-join': 'round',
          visibility: displayModeRef.current === 'routes' ? 'visible' : 'none',
        },
        paint: {
          'line-color': '#ffffff',
          'line-opacity': 0.92,
          'line-width': ['interpolate', ['linear'], ['zoom'], 10, 6.5, 13, 10.5, 16, 15.5],
        },
      });

      map.addLayer({
        id: 'route-network-lines',
        type: 'line',
        source: 'route-network',
        layout: {
          'line-cap': 'round',
          'line-join': 'round',
          'line-sort-key': ['get', 'sort_key'],
          visibility: displayModeRef.current === 'routes' ? 'visible' : 'none',
        },
        paint: {
          'line-color': ['get', 'display_color'],
          'line-opacity': ['get', 'display_opacity'],
          'line-width': [
            'interpolate',
            ['linear'],
            ['zoom'],
            10,
            [
              '+',
              ['case', ['==', ['get', 'is_selected'], 1], 1.6, 0],
              [
                'match',
                ['get', 'level'],
                'severe',
                2.8,
                'congested',
                2.1,
                'moderate',
                1.6,
                'free_flow',
                1.2,
                0.8,
              ],
            ],
            13,
            [
              '+',
              ['case', ['==', ['get', 'is_selected'], 1], 2.4, 0],
              [
                'match',
                ['get', 'level'],
                'severe',
                5.4,
                'congested',
                3.9,
                'moderate',
                2.8,
                'free_flow',
                2.2,
                1.3,
              ],
            ],
            16,
            [
              '+',
              ['case', ['==', ['get', 'is_selected'], 1], 3.2, 0],
              [
                'match',
                ['get', 'level'],
                'severe',
                9.0,
                'congested',
                6.4,
                'moderate',
                4.6,
                'free_flow',
                3.4,
                2.0,
              ],
            ],
          ],
        },
      });

      // 3. Spaced Directional Arrows along Selected Route (S11.2)
      if (!map.hasImage('route-arrow-icon')) {
        map.addImage('route-arrow-icon', createDirectionArrowImage(), { pixelRatio: 2 });
      }

      map.addSource('route-arrows', {
        type: 'geojson',
        data: (routeArrowsRef.current as any) || EMPTY_FC,
      });

      map.addLayer({
        id: 'route-direction-arrows',
        type: 'symbol',
        source: 'route-arrows',
        layout: {
          'icon-image': 'route-arrow-icon',
          'icon-size': ['interpolate', ['linear'], ['zoom'], 10, 0.72, 13, 0.95, 16, 1.2],
          'icon-rotate': ['get', 'bearing'],
          'icon-rotation-alignment': 'map',
          'icon-allow-overlap': false,
          'icon-padding': 16,
          visibility: displayModeRef.current === 'routes' ? 'visible' : 'none',
        },
        paint: {
          'icon-opacity': 0.92,
        },
      });

      // 4. Parade Closure Polygon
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

      // 5. Highlighted Action Cell Outline (S11.4)
      map.addSource('highlight-cell', {
        type: 'geojson',
        data: (highlightRef.current as any) || EMPTY_FC,
      });

      map.addLayer({
        id: 'highlight-cell-outline',
        type: 'line',
        source: 'highlight-cell',
        paint: {
          'line-color': '#0f172a',
          'line-width': 3.5,
          'line-opacity': 0.95,
        },
      });

      // 6. Action Mode Clean Circle Markers (replaces blocky squares in Tab Hành động)
      map.addSource('action-points', {
        type: 'geojson',
        data: (actionPointsRef.current as any) || EMPTY_FC,
      });

      map.addLayer({
        id: 'action-points-circles',
        type: 'circle',
        source: 'action-points',
        layout: {
          'circle-sort-key': ['get', 'sort_key'],
        },
        paint: {
          'circle-radius': [
            'interpolate',
            ['linear'],
            ['zoom'],
            10,
            ['case', ['==', ['get', 'is_selected'], 1], 7.5, ['coalesce', ['get', 'radius'], 4.5]],
            13,
            ['case', ['==', ['get', 'is_selected'], 1], 10.5, ['+', ['coalesce', ['get', 'radius'], 5.5], 1.5]],
            16,
            ['case', ['==', ['get', 'is_selected'], 1], 14, ['+', ['coalesce', ['get', 'radius'], 7], 3]],
          ],
          'circle-color': ['get', 'display_color'],
          'circle-opacity': ['get', 'display_opacity'],
          'circle-stroke-color': ['case', ['==', ['get', 'is_selected'], 1], '#0f172a', '#ffffff'],
          'circle-stroke-width': ['case', ['==', ['get', 'is_selected'], 1], 3.2, 1.8],
        },
      });

      map.on('mousemove', 'action-points-circles', (e) => {
        map.getCanvas().style.cursor = 'pointer';
        const feat = e.features?.[0];
        if (!feat || !feat.properties) return;
        const p = feat.properties as Record<string, any>;
        const html = `
          <div style="font-family:system-ui,sans-serif;font-size:12px;line-height:1.4;min-width:190px">
            <div style="font-weight:700;color:#0f172a">${p.label || p.cell_id}</div>
            <div style="font-size:10px;color:#64748b;margin-bottom:3px">${p.cell_id}</div>
            ${p.extra_metric ? `<div style="font-weight:600;color:#b91c1c">${p.extra_metric}</div>` : ''}
            ${p.window_start ? `<div style="font-size:10px;color:#475569;margin-top:2px">${p.window_start}</div>` : ''}
          </div>
        `;
        popup.setLngLat(e.lngLat).setHTML(html).addTo(map);
      });

      map.on('mouseleave', 'action-points-circles', () => {
        map.getCanvas().style.cursor = '';
        popup.remove();
      });

      // Hover tooltips — Grid cells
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

      // Hover tooltips — Route network lines
      map.on('mousemove', 'route-network-lines', (e) => {
        map.getCanvas().style.cursor = 'pointer';
        const feat = e.features?.[0];
        if (!feat || !feat.properties) return;
        const p = feat.properties as Record<string, any>;
        const lvl = String(p.level || 'no_data');
        const lvlLabel =
          lvl === 'no_data'
            ? 'Không có dữ liệu cửa sổ'
            : CONGESTION_LABELS[lvl as CongestionLevel] || lvl;
        const speedLine =
          lvl !== 'no_data' && p.speed_kmh != null && p.v_ff_kmh != null
            ? `<div><b>${Number(p.speed_kmh).toFixed(1)} km/h</b> / v_ff ${Number(p.v_ff_kmh).toFixed(1)} km/h (r=${Number(p.r_value).toFixed(2)})</div>`
            : `<div style="color:#64748b">Chưa có xe đi qua ô trung điểm trong cửa sổ này</div>`;
        const html = `
          <div style="font-family:system-ui,sans-serif;font-size:12px;line-height:1.4;min-width:195px">
            <div style="font-weight:700;color:#0f172a">${p.cell_label || p.cell_id}</div>
            <div style="font-size:10px;color:#0f766e;font-weight:700;margin-bottom:3px">Tuyến: ${p.routes_label}</div>
            ${speedLine}
            <div>Mức: <b>${lvlLabel}</b></div>
            <div style="font-size:10px;color:#64748b">Ô trung điểm: ${p.cell_id} · n_obs=${p.n_obs}</div>
          </div>
        `;
        popup.setLngLat(e.lngLat).setHTML(html).addTo(map);
      });

      map.on('mouseleave', 'route-network-lines', () => {
        map.getCanvas().style.cursor = '';
        popup.remove();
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

  // Update layer visibilities when displayMode changes
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded) return;
    if (map.getLayer('traffic-cells-fill')) {
      map.setLayoutProperty(
        'traffic-cells-fill',
        'visibility',
        displayMode === 'cells' ? 'visible' : 'none',
      );
    }
    if (map.getLayer('route-network-selected-casing')) {
      map.setLayoutProperty(
        'route-network-selected-casing',
        'visibility',
        displayMode === 'routes' ? 'visible' : 'none',
      );
    }
    if (map.getLayer('route-network-lines')) {
      map.setLayoutProperty(
        'route-network-lines',
        'visibility',
        displayMode === 'routes' ? 'visible' : 'none',
      );
    }
    if (map.getLayer('route-direction-arrows')) {
      map.setLayoutProperty(
        'route-direction-arrows',
        'visibility',
        displayMode === 'routes' ? 'visible' : 'none',
      );
    }
    map.triggerRepaint();
  }, [displayMode, mapLoaded]);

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
    const src = map.getSource('route-network') as maplibregl.GeoJSONSource | undefined;
    if (src) {
      src.setData((routeNetworkGeoJSON as any) || EMPTY_FC);
      map.triggerRepaint();
    }
  }, [routeNetworkGeoJSON, mapLoaded]);

  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded) return;
    const src = map.getSource('route-arrows') as maplibregl.GeoJSONSource | undefined;
    if (src) {
      src.setData((routeArrowsGeoJSON as any) || EMPTY_FC);
      map.triggerRepaint();
    }
  }, [routeArrowsGeoJSON, mapLoaded]);

  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded) return;
    const src = map.getSource('highlight-cell') as maplibregl.GeoJSONSource | undefined;
    if (src) {
      src.setData((highlightGeoJSON as any) || EMPTY_FC);
      map.triggerRepaint();
    }
  }, [highlightGeoJSON, mapLoaded]);

  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded) return;
    const src = map.getSource('action-points') as maplibregl.GeoJSONSource | undefined;
    if (src) {
      src.setData((actionPointsGeoJSON as any) || EMPTY_FC);
      map.triggerRepaint();
    }
  }, [actionPointsGeoJSON, mapLoaded]);

  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded || !fitBoundsTarget) return;
    const [minLng, minLat, maxLng, maxLat] = fitBoundsTarget;
    map.fitBounds(
      [
        [minLng, minLat],
        [maxLng, maxLat],
      ],
      { padding: { top: 90, bottom: 110, left: 360, right: 370 }, maxZoom: 14.5, duration: 650 },
    );
  }, [fitBoundsTarget, mapLoaded]);

  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded || !flyToTarget) return;
    map.flyTo({
      center: flyToTarget.center,
      zoom: flyToTarget.zoom ?? 15.2,
      duration: 650,
    });
  }, [flyToTarget, mapLoaded]);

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
