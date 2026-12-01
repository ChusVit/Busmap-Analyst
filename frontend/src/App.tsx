import React, { useCallback, useEffect, useMemo, useState } from 'react';
import {
  BusProbe,
  CorridorDetail,
  CorridorGeoJSON,
  HorizonType,
  ReplayStatus,
  ScenarioType,
} from './types/traffic';
import {
  connectTrafficWebSocket,
  controlReplay,
  fetchCorridorDetail,
  fetchLiveTraffic,
  fetchRoutes,
} from './services/api';
import { TopControlBar } from './components/TopControlBar';
import { TrafficMap } from './components/TrafficMap';
import { ReplayDock } from './components/ReplayDock';
import { TrafficLegend } from './components/TrafficLegend';
import { CorridorDrawer } from './components/CorridorDrawer';
import { InsightsDashboard } from './components/InsightsDashboard';

export default function App() {
  const [activeTab, setActiveTab] = useState<'map' | 'insights'>('map');
  const [horizon, setHorizon] = useState<HorizonType>('now');
  const [searchQuery, setSearchQuery] = useState('');
  const [selectedRoute, setSelectedRoute] = useState('');
  const [routes, setRoutes] = useState<string[]>([]);
  const [showBuses, setShowBuses] = useState(true);
  const [wsConnected, setWsConnected] = useState(false);

  const [replayStatus, setReplayStatus] = useState<ReplayStatus | null>(null);
  const [rawGeojson, setRawGeojson] = useState<CorridorGeoJSON | null>(null);
  const [buses, setBuses] = useState<BusProbe[]>([]);

  const [selectedCorridorId, setSelectedCorridorId] = useState<string | null>(null);
  const [corridorDetail, setCorridorDetail] = useState<CorridorDetail | null>(null);
  const [flyToCoords, setFlyToCoords] = useState<[number, number] | null>(null);

  // Initial REST fetch + route list
  useEffect(() => {
    fetchLiveTraffic()
      .then((res) => {
        setReplayStatus(res.replay);
        setRawGeojson(res.geojson);
      })
      .catch(console.error);
    fetchRoutes().then(setRoutes).catch(console.error);
  }, []);

  // Live WebSocket stream
  useEffect(() => {
    const disconnect = connectTrafficWebSocket(
      (payload) => {
        setReplayStatus(payload.replay);
        setRawGeojson(payload.geojson);
        setBuses(payload.buses);
      },
      setWsConnected
    );
    return disconnect;
  }, []);

  // Refresh corridor detail drawer whenever selection or stream updates
  useEffect(() => {
    if (!selectedCorridorId) {
      setCorridorDetail(null);
      return;
    }
    fetchCorridorDetail(selectedCorridorId)
      .then(setCorridorDetail)
      .catch(console.error);
  }, [selectedCorridorId, replayStatus?.sim_time_vn]);

  // Filter GeoJSON by search query & bus route
  const filteredGeojson = useMemo<CorridorGeoJSON | null>(() => {
    if (!rawGeojson) return null;
    const q = searchQuery.trim().toLowerCase();
    return {
      type: 'FeatureCollection',
      features: rawGeojson.features.filter((f) => {
        const p = f.properties;
        const matchRoute = !selectedRoute || p.bus_routes.includes(selectedRoute);
        const matchQuery =
          !q ||
          p.name.toLowerCase().includes(q) ||
          p.district.toLowerCase().includes(q);
        return matchRoute && matchQuery;
      }),
    };
  }, [rawGeojson, searchQuery, selectedRoute]);

  const filteredBuses = useMemo(() => {
    if (!selectedRoute) return buses;
    return buses.filter((b) => b.route_no === selectedRoute);
  }, [buses, selectedRoute]);

  const handleSelectCorridor = useCallback(
    (corridorId: string) => {
      setSelectedCorridorId(corridorId);
      const feat = rawGeojson?.features.find((f) => f.properties.corridor_id === corridorId);
      if (feat) {
        setFlyToCoords([feat.properties.center_lng, feat.properties.center_lat]);
      }
    },
    [rawGeojson]
  );

  const handleReplayControl = useCallback(
    async (payload: {
      action?: 'play' | 'pause' | 'reset' | 'configure';
      speed_multiplier?: number;
      scenario?: ScenarioType;
    }) => {
      try {
        const updated = await controlReplay(payload);
        setReplayStatus(updated);
      } catch (err) {
        console.error(err);
      }
    },
    []
  );

  return (
    <div className="relative w-screen h-screen bg-slate-950 overflow-hidden">
      <TopControlBar
        activeTab={activeTab}
        onTabChange={setActiveTab}
        horizon={horizon}
        onHorizonChange={setHorizon}
        searchQuery={searchQuery}
        onSearchChange={setSearchQuery}
        selectedRoute={selectedRoute}
        routes={routes}
        onRouteChange={setSelectedRoute}
        showBuses={showBuses}
        onToggleBuses={() => setShowBuses((v) => !v)}
        wsConnected={wsConnected}
      />

      {activeTab === 'map' ? (
        <>
          <TrafficMap
            geojson={filteredGeojson}
            buses={filteredBuses}
            horizon={horizon}
            showBuses={showBuses}
            selectedCorridorId={selectedCorridorId}
            flyToCoords={flyToCoords}
            onSelectCorridor={handleSelectCorridor}
          />
          <TrafficLegend />
          <ReplayDock status={replayStatus} onControl={handleReplayControl} />
          <CorridorDrawer
            detail={corridorDetail}
            onClose={() => setSelectedCorridorId(null)}
            onSelectCorridor={handleSelectCorridor}
          />
        </>
      ) : (
        <InsightsDashboard />
      )}
    </div>
  );
}
