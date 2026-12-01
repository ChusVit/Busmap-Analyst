import React, { useCallback, useEffect, useMemo, useState } from 'react';
import {
  ActiveTripOverlay,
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
import { TripPlannerPanel } from './components/TripPlannerPanel';

export default function App() {
  const [activeTab, setActiveTab] = useState<'map' | 'insights'>('map');
  const [horizon, setHorizon] = useState<HorizonType>('now');
  const [searchQuery, setSearchQuery] = useState('');
  const [selectedRoute, setSelectedRoute] = useState('');
  const [routes, setRoutes] = useState<string[]>([]);
  const [showBuses, setShowBuses] = useState(true);
  const [showPlanner, setShowPlanner] = useState(false);
  const [wsConnected, setWsConnected] = useState(false);

  const [replayStatus, setReplayStatus] = useState<ReplayStatus | null>(null);
  const [rawGeojson, setRawGeojson] = useState<CorridorGeoJSON | null>(null);
  const [routeGeojson, setRouteGeojson] = useState<CorridorGeoJSON | null>(null);
  const [buses, setBuses] = useState<BusProbe[]>([]);

  const [selectedCorridorId, setSelectedCorridorId] = useState<string | null>(null);
  const [corridorDetail, setCorridorDetail] = useState<CorridorDetail | null>(null);
  const [flyToCoords, setFlyToCoords] = useState<[number, number] | null>(null);
  const [tripOverlay, setTripOverlay] = useState<ActiveTripOverlay | null>(null);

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

  // Fetch single continuous route geometry whenever a specific bus route is selected or stream ticks
  useEffect(() => {
    if (!selectedRoute) {
      setRouteGeojson(null);
      return;
    }
    fetchLiveTraffic(selectedRoute)
      .then((res) => {
        setRouteGeojson(res.geojson);
        // Center map on the midpoint of the selected route when first selected
        const feats = res.geojson.features;
        if (feats.length > 0) {
          const midFeat = feats[Math.floor(feats.length / 2)];
          setFlyToCoords([midFeat.properties.center_lng, midFeat.properties.center_lat]);
        }
      })
      .catch(console.error);
  }, [selectedRoute]);

  // Keep selected route's traffic colors updated on every WebSocket tick (without re-flying the camera)
  useEffect(() => {
    if (!selectedRoute || !replayStatus?.sim_time_vn) return;
    fetchLiveTraffic(selectedRoute)
      .then((res) => setRouteGeojson(res.geojson))
      .catch(console.error);
  }, [selectedRoute, replayStatus?.sim_time_vn]);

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

  // When Trip Planner has an active route focused, hide all other background corridors to keep the map uncluttered
  const filteredGeojson = useMemo<CorridorGeoJSON | null>(() => {
    if (tripOverlay) {
      return { type: 'FeatureCollection', features: [] };
    }
    if (selectedRoute && routeGeojson) {
      return routeGeojson;
    }
    if (!rawGeojson) return null;
    const q = searchQuery.trim().toLowerCase();
    return {
      type: 'FeatureCollection',
      features: rawGeojson.features.filter((f) => {
        const p = f.properties;
        return (
          !q ||
          p.name.toLowerCase().includes(q) ||
          p.district.toLowerCase().includes(q)
        );
      }),
    };
  }, [rawGeojson, routeGeojson, searchQuery, selectedRoute, tripOverlay]);

  const filteredBuses = useMemo(() => {
    if (tripOverlay) {
      return buses.filter((b) => b.route_no === tripOverlay.route_no);
    }
    if (!selectedRoute) return buses;
    return buses.filter((b) => b.route_no === selectedRoute);
  }, [buses, selectedRoute, tripOverlay]);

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
    <div className="relative w-screen h-screen bg-[#F7F8FA] overflow-hidden">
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
        showPlanner={showPlanner}
        onTogglePlanner={() => setShowPlanner((v) => !v)}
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
            tripOverlay={tripOverlay}
            onSelectCorridor={handleSelectCorridor}
          />
          {!showPlanner && <TrafficLegend />}
          <ReplayDock status={replayStatus} onControl={handleReplayControl} />
          <TripPlannerPanel
            isOpen={showPlanner}
            currentScenario={replayStatus?.scenario || 'weekday_rush'}
            onClose={() => {
              setShowPlanner(false);
              setTripOverlay(null);
            }}
            onShowTripOverlay={(overlay) => setTripOverlay(overlay)}
          />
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
