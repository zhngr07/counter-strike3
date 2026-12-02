import express from 'express';
import fs from 'fs';
import http from 'http';
import path from 'path';
import crypto from 'crypto';
import { Server } from 'socket.io';
import { createServer as createViteServer } from 'vite';
import {
  applyRankedMatchProgression,
  canMatchPlayers,
  getMatchmakingMmrTolerance,
} from './src/game/ranked';
import {
  calculateRoundEconomy,
  calculateWeaponDamage,
  canAffordPurchase,
  checkMatchWinner,
  clampMoney,
  getModeConfig,
  getStartingMoney,
  hasLineOfSight,
  resolvePlayerCollisions,
} from './src/game/rules';
import {
  chooseBotBuyWeapon,
  stepBotAI,
  type BotAgentState,
  type BotEntityView,
} from './src/game/bots';
import {
  dedupeRoomPlayersByPlayerId,
  formatChatEntry,
  isDuplicateActionId,
} from './src/game/netLogic';
import {
  AGENT_PRESETS,
  getConditionFloatBounds,
  getConditionPrice,
  getSellBackPrice,
  getStoreItemById,
  SKIN_CONDITIONS,
  STORE_CATALOG,
} from './src/game/skins';
import {
  CASES_CATALOG,
  CASE_KEY_PRICE,
  CASE_TIER_ODDS,
  getCaseById,
  resolveCaseRoll,
} from './src/game/cases';
import { createDefaultProfile, migrateProfile } from './src/game/storage';
import { MAPS } from './src/game/maps';
import { GRENADES, WEAPONS } from './src/game/weapons';
import type {
  AgentId,
  CaseHistoryRecord,
  CaseTierRarity,
  CompetitiveRankId,
  ErrorLogEntry,
  GameModeId,
  GrenadeId,
  HitZone,
  MapId,
  MatchHistoryRecord,
  OwnedCosmeticItem,
  PlayerProfile,
  PurchaseRecord,
  RoomMatchSettings,
  RoundPhase,
  ServerRegion,
  SkinCondition,
  Team,
  WeaponId,
} from './src/game/types';

// =====================================================================
// PERSISTENCE LAYER (Atomic JSON DB under ./data/db.json)
// =====================================================================
const DATA_DIR = path.resolve(process.cwd(), 'data');
const DB_PATH = path.resolve(DATA_DIR, 'db.json');

interface ServerAccountData {
  profile: PlayerProfile;
  ownedItems: OwnedCosmeticItem[];
  equippedSkins: Partial<Record<WeaponId, string>>;
  equippedGloves: string;
  equippedSticker: string;
  favoriteItemIds: string[];
  purchaseHistory: PurchaseRecord[];
  matchHistory: MatchHistoryRecord[];
}

interface DatabaseSchema {
  accounts: Record<string, ServerAccountData>;
  settledMatchIds: string[];
  issuedTokens: Record<string, { playerId: string; mode: GameModeId; mapId: MapId; createdAt: number }>;
  processedIdempotency: Record<string, { at: number; response: unknown }>;
  errorLogs: ErrorLogEntry[];
}

function secureRandom(): number {
  return crypto.randomInt(0, 1000000) / 1000000;
}

function createDefaultAccount(playerId: string, callsign = 'Vanguard-01'): ServerAccountData {
  const now = new Date().toISOString();
  const starterOwned: OwnedCosmeticItem[] = [
    { instanceId: 'own-ak47-std', itemId: 'ak47_standard', condition: 'Factory New', floatValue: 0.02, acquiredAt: now },
    { instanceId: 'own-ak47-slate', itemId: 'ak47_slate', condition: 'Field-Tested', floatValue: 0.24, acquiredAt: now },
    { instanceId: 'own-m4a4-std', itemId: 'm4a4_standard', condition: 'Factory New', floatValue: 0.03, acquiredAt: now },
    { instanceId: 'own-m4a4-dune', itemId: 'm4a4_dune', condition: 'Minimal Wear', floatValue: 0.11, acquiredAt: now },
    { instanceId: 'own-m4a1s-std', itemId: 'm4a1s_standard', condition: 'Factory New', floatValue: 0.04, acquiredAt: now },
    { instanceId: 'own-awp-std', itemId: 'awp_standard', condition: 'Factory New', floatValue: 0.03, acquiredAt: now },
    { instanceId: 'own-deagle-std', itemId: 'deagle_standard', condition: 'Minimal Wear', floatValue: 0.09, acquiredAt: now },
    { instanceId: 'own-usps-std', itemId: 'usps_standard', condition: 'Factory New', floatValue: 0.02, acquiredAt: now },
    { instanceId: 'own-glock-std', itemId: 'glock18_standard', condition: 'Factory New', floatValue: 0.05, acquiredAt: now },
    { instanceId: 'own-p90-std', itemId: 'p90_standard', condition: 'Field-Tested', floatValue: 0.21, acquiredAt: now },
    { instanceId: 'own-mp5sd-std', itemId: 'mp5sd_standard', condition: 'Factory New', floatValue: 0.04, acquiredAt: now },
    { instanceId: 'own-knife-std', itemId: 'tactical_knife_standard', condition: 'Factory New', floatValue: 0.01, acquiredAt: now },
    { instanceId: 'own-karambit-std', itemId: 'karambit_standard', condition: 'Minimal Wear', floatValue: 0.08, acquiredAt: now },
    { instanceId: 'own-gloves-std', itemId: 'gloves_standard', condition: 'Factory New', floatValue: 0.02, acquiredAt: now },
    { instanceId: 'own-sticker-none', itemId: 'sticker_none', condition: 'Factory New', floatValue: 0.01, acquiredAt: now },
  ];

  const profile = createDefaultProfile(playerId);
  profile.callsign = callsign.slice(0, 20) || 'Vanguard-01';

  return {
    profile,
    ownedItems: starterOwned,
    equippedSkins: {
      ak47: 'ak47_slate',
      m4a4: 'm4a4_dune',
      karambit: 'karambit_standard',
    },
    equippedGloves: 'gloves_standard',
    equippedSticker: 'sticker_none',
    favoriteItemIds: ['ak47_slate'],
    purchaseHistory: [],
    matchHistory: [],
  };
}

function loadDatabase(): DatabaseSchema {
  try {
    if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
    if (fs.existsSync(DB_PATH)) {
      const parsed = JSON.parse(fs.readFileSync(DB_PATH, 'utf8'));
      return {
        accounts: parsed.accounts || {},
        settledMatchIds: Array.isArray(parsed.settledMatchIds) ? parsed.settledMatchIds : [],
        issuedTokens: parsed.issuedTokens || {},
        processedIdempotency: parsed.processedIdempotency || {},
        errorLogs: Array.isArray(parsed.errorLogs) ? parsed.errorLogs : [],
      };
    }
  } catch (err) {
    console.error('[DB] Failed reading db.json, initializing fresh store:', err);
  }
  return { accounts: {}, settledMatchIds: [], issuedTokens: {}, processedIdempotency: {}, errorLogs: [] };
}

let db = loadDatabase();
let persistTimer: NodeJS.Timeout | null = null;

function persistDatabaseNow() {
  try {
    if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
    const tmp = `${DB_PATH}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(db, null, 2), 'utf8');
    fs.renameSync(tmp, DB_PATH);
  } catch (err) {
    console.error('[DB] Failed persisting db.json:', err);
  }
}

function schedulePersist() {
  if (persistTimer) return;
  persistTimer = setTimeout(() => {
    persistTimer = null;
    persistDatabaseNow();
  }, 400);
}

function getOrCreateAccount(playerId: string, callsign?: string): ServerAccountData {
  const cleanId = sanitizeId(playerId);
  if (!db.accounts[cleanId]) {
    db.accounts[cleanId] = createDefaultAccount(cleanId, callsign);
    schedulePersist();
  } else {
    db.accounts[cleanId].profile = migrateProfile(db.accounts[cleanId].profile, cleanId);
  }
  return db.accounts[cleanId];
}

function sanitizeId(raw: unknown): string {
  const s = String(raw || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 64);
  return s || `op-${crypto.randomUUID().slice(0, 8)}`;
}

function recordErrorLog(source: ErrorLogEntry['source'], message: string, stack?: string) {
  const entry: ErrorLogEntry = {
    id: `err-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
    timestamp: new Date().toISOString(),
    source,
    message: String(message).slice(0, 500),
    stack: stack ? String(stack).slice(0, 1200) : undefined,
  };
  db.errorLogs = [entry, ...db.errorLogs].slice(0, 100);
  schedulePersist();
}

// =====================================================================
// SERVER-AUTHORITATIVE MULTIPLAYER TYPES & STATE
// =====================================================================
interface PosSnapshot {
  t: number;
  x: number;
  y: number;
  z: number;
}

interface ServerPlayer {
  id: string; // current socket id or bot id
  playerId: string; // persistent profile id
  isBot?: boolean;
  name: string;
  avatarId: string;
  level: number;
  rank: CompetitiveRankId | null;
  premierRating: number;
  mmr: number;
  team: Team;
  agentId: AgentId;
  ready: boolean;
  connected: boolean;
  disconnectedAt?: number;
  mapVote?: MapId;
  x: number;
  y: number;
  z: number;
  vy?: number;
  grounded?: boolean;
  yaw: number;
  pitch: number;
  hp: number;
  armor: number;
  hasHelmet: boolean;
  hasDefuseKit: boolean;
  hasBomb: boolean;
  money: number;
  alive: boolean;
  weaponId: WeaponId;
  ownedPrimary?: WeaponId | null;
  secondaryWeaponId?: WeaponId;
  grenades?: GrenadeId[];
  ammoInMag?: number;
  ammoReserve?: number;
  reloading?: boolean;
  reloadTimer?: number;
  fireTimer?: number;
  crouching: boolean;
  kills: number;
  deaths: number;
  assists: number;
  score: number;
  ping: number;
  lastSeq: number;
  respawnTimer: number;
  posHistory: PosSnapshot[];
  lastShotAt: number;
  serverWeaponLockUntil?: number;
  botAgent?: BotAgentState;
}

interface ServerRoom {
  id: string;
  inviteCode: string;
  name: string;
  mode: GameModeId;
  mapId: MapId;
  region: ServerRegion;
  hostId: string;
  isPrivate: boolean;
  status: 'lobby' | 'playing';
  matchInstanceId: string;
  seenActionIds: Set<string>;
  seenActionQueue: string[];
  tickRateHz: number;
  serverResponseMs: number;
  lastTickAt: number;
  settings: RoomMatchSettings;
  scoreT: number;
  scoreCT: number;
  roundNumber: number;
  roundPhase: RoundPhase;
  phaseTimeRemaining: number;
  tLossStreak: number;
  ctLossStreak: number;
  bombPlanted: boolean;
  bombSite: 'A' | 'B' | null;
  bombPos: { x: number; y: number; z: number } | null;
  droppedBombPos: { x: number; y: number; z: number } | null;
  bombTimer: number;
  botPlantTimer?: number;
  botPlantingId?: string | null;
  botDefuseTimer?: number;
  botDefusingId?: string | null;
  snapshotSeq: number;
  players: Map<string, ServerPlayer>; // keyed by socket id or bot id
}

interface QueuedPlayer {
  socketId: string;
  playerId: string;
  name: string;
  avatarId: string;
  level: number;
  mmr: number;
  rank: CompetitiveRankId | null;
  premierRating: number;
  mode: GameModeId;
  region: ServerRegion;
  joinedAtMs: number;
}

const PORT = 3000;
const rooms = new Map<string, ServerRoom>();
const socketToRoom = new Map<string, string>();
const socketIdentity = new Map<string, { playerId: string }>();
const matchmakingQueue = new Map<string, QueuedPlayer>(); // keyed by socketId

function generateInviteCode(): string {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  for (let i = 0; i < 6; i++) code += chars[Math.floor(Math.random() * chars.length)];
  return code;
}

function serializeRoomSummaries() {
  return Array.from(rooms.values())
    .filter((r) => !r.isPrivate)
    .map((r) => {
      const host = r.players.get(r.hostId);
      const cfg = getModeConfig(r.mode);
      return {
        id: r.id,
        inviteCode: r.inviteCode,
        name: r.name,
        mode: r.mode,
        mapId: r.mapId,
        region: r.region,
        hostName: host?.name || 'Host',
        playerCount: r.players.size,
        maxPlayers: cfg.teamSize * 2,
        status: r.status,
        isPrivate: r.isPrivate,
      };
    });
}

function serializeRoomState(room: ServerRoom) {
  const mapVotes: Record<MapId, number> = {
    desert_strike: 0,
    urban_mirage: 0,
    industrial_factory: 0,
  };
  for (const p of room.players.values()) {
    if (p.mapVote && mapVotes[p.mapVote] !== undefined) {
      mapVotes[p.mapVote] += 1;
    }
  }
  return {
    id: room.id,
    inviteCode: room.inviteCode,
    name: room.name,
    mode: room.mode,
    mapId: room.mapId,
    region: room.region,
    hostId: room.hostId,
    isPrivate: room.isPrivate,
    status: room.status,
    mapVotes,
    settings: room.settings,
    players: Array.from(room.players.values()).map((p) => ({
      id: p.id,
      playerId: p.playerId,
      name: p.name,
      avatarId: p.avatarId,
      level: p.level,
      rank: p.rank,
      premierRating: p.premierRating,
      team: p.team,
      ready: p.ready,
      connected: p.connected,
      kills: p.kills,
      deaths: p.deaths,
      assists: p.assists,
      ping: p.ping,
      mapVote: p.mapVote,
      agentId: p.agentId,
      isBot: Boolean(p.isBot),
    })),
  };
}

function createServerBotPlayer(
  botId: string,
  name: string,
  team: Team,
  mapId: MapId,
  mode: GameModeId
): ServerPlayer {
  const map = MAPS[mapId] || MAPS.desert_strike;
  const sp = team === 'T' ? map.spawnsT[0] : map.spawnsCT[0];
  const secondary: WeaponId = team === 'T' ? 'glock18' : 'usps';
  const primary: WeaponId | null =
    mode === 'deathmatch' ? (team === 'T' ? 'ak47' : 'm4a4') : null;
  const active = primary || secondary;
  const teamAgents = AGENT_PRESETS.filter((ag) => ag.team === team);
  const hash = botId.split('').reduce((acc, ch) => acc + ch.charCodeAt(0), 0);
  const agentId = teamAgents[hash % teamAgents.length]?.id || (team === 'T' ? 't_viper' : 'ct_vanguard');

  return {
    id: botId,
    playerId: botId,
    isBot: true,
    name,
    avatarId: 'avatar_vanguard',
    level: 10,
    rank: null,
    premierRating: 0,
    mmr: 1200,
    team,
    agentId,
    ready: true,
    connected: true,
    x: sp.x,
    y: sp.y,
    z: sp.z,
    vy: 0,
    grounded: true,
    yaw: sp.yaw,
    pitch: 0,
    hp: 100,
    armor: mode === 'deathmatch' || mode === 'arms_race' ? 100 : 0,
    hasHelmet: mode === 'deathmatch' || mode === 'arms_race',
    hasDefuseKit: false,
    hasBomb: false,
    money: getStartingMoney(mode),
    alive: true,
    weaponId: active,
    ownedPrimary: primary,
    secondaryWeaponId: secondary,
    grenades: [],
    ammoInMag: WEAPONS[active].magazineSize,
    ammoReserve: WEAPONS[active].reserveAmmo,
    reloading: false,
    reloadTimer: 0,
    fireTimer: 0,
    crouching: false,
    kills: 0,
    deaths: 0,
    assists: 0,
    score: 0,
    ping: 0,
    lastSeq: 0,
    respawnTimer: 0,
    posHistory: [],
    lastShotAt: 0,
    botAgent: {
      id: botId,
      targetWaypointId: null,
      path: [],
      repathTimer: Math.random() * 1.2,
      fireCooldown: 0.4,
      burstCounter: 0,
      strafeDir: Math.random() < 0.5 ? -1 : 1,
      strafeTimer: 1.0,
      reactionTimer: 0.28,
      spottedEnemyId: null,
      preferredSite: Math.random() < 0.5 ? 'A' : 'B',
      lastX: sp.x,
      lastZ: sp.z,
      stuckTime: 0,
      unstuckTimer: 0,
      unstuckYawOffset: 0,
      heardPos: null,
      heardTimer: 0,
    },
  };
}

function createServerPlayerFromIdentity(
  socketId: string,
  playerId: string,
  team: Team,
  overrideName?: string
): ServerPlayer {
  const acc = getOrCreateAccount(playerId, overrideName);
  const map = MAPS.desert_strike;
  const sp = team === 'T' ? map.spawnsT[0] : map.spawnsCT[0];
  return {
    id: socketId,
    playerId: acc.profile.playerId,
    isBot: false,
    name: (overrideName || acc.profile.callsign).slice(0, 20),
    avatarId: acc.profile.avatarId,
    level: acc.profile.level,
    rank: acc.profile.competitiveRank,
    premierRating: acc.profile.premierRating,
    mmr: acc.profile.competitiveMmr,
    team,
    agentId: team === 'T' ? acc.profile.equippedAgentT : acc.profile.equippedAgentCT,
    ready: true,
    connected: true,
    x: sp.x,
    y: sp.y,
    z: sp.z,
    yaw: sp.yaw,
    pitch: 0,
    hp: 100,
    armor: 0,
    hasHelmet: false,
    hasDefuseKit: false,
    hasBomb: false,
    money: 800,
    alive: true,
    weaponId: team === 'T' ? 'glock18' : 'usps',
    ownedPrimary: null,
    secondaryWeaponId: team === 'T' ? 'glock18' : 'usps',
    grenades: [],
    reloading: false,
    crouching: false,
    kills: 0,
    deaths: 0,
    assists: 0,
    score: 0,
    ping: 18,
    lastSeq: 0,
    respawnTimer: 0,
    posHistory: [],
    lastShotAt: 0,
  };
}

function resetServerRound(room: ServerRoom, io: Server, isFirstRound: boolean) {
  const cfg = getModeConfig(room.mode);
  const map = MAPS[room.mapId] || MAPS.desert_strike;
  room.roundPhase = cfg.freezeTime > 0 ? 'freeze' : 'live';
  room.phaseTimeRemaining = cfg.freezeTime > 0 ? cfg.freezeTime : cfg.roundDuration;
  room.bombPlanted = false;
  room.bombSite = null;
  room.bombPos = null;
  room.droppedBombPos = null;
  room.bombTimer = 40;
  room.botPlantTimer = 0;
  room.botPlantingId = null;
  room.botDefuseTimer = 0;
  room.botDefusingId = null;

  if (!isFirstRound && (room.mode === 'competitive' || room.mode === 'premier') && room.roundNumber === Math.floor(room.settings.maxRounds / 2) + 1) {
    const tmp = room.scoreT;
    room.scoreT = room.scoreCT;
    room.scoreCT = tmp;
    for (const p of room.players.values()) {
      p.team = p.team === 'T' ? 'CT' : 'T';
      if (!p.isBot) {
        const pAcc = getOrCreateAccount(p.playerId, p.name);
        p.agentId = p.team === 'T' ? pAcc.profile.equippedAgentT : pAcc.profile.equippedAgentCT;
      }
      p.money = getStartingMoney(room.mode);
      p.armor = 0;
      p.hasHelmet = false;
      p.hasDefuseKit = false;
      p.ownedPrimary = null;
      p.secondaryWeaponId = p.team === 'T' ? 'glock18' : 'usps';
      p.weaponId = p.secondaryWeaponId;
      p.grenades = [];
    }
  }

  let tIdx = 0;
  let ctIdx = 0;
  let assignedBomb = false;

  for (const p of room.players.values()) {
    const spList = p.team === 'T' ? map.spawnsT : map.spawnsCT;
    const sp = spList[(p.team === 'T' ? tIdx++ : ctIdx++) % spList.length];
    p.x = sp.x;
    p.y = sp.y;
    p.z = sp.z;
    p.vy = 0;
    p.grounded = true;
    p.yaw = sp.yaw;
    p.pitch = 0;
    p.hp = 100;
    p.alive = true;
    p.hasBomb = false;
    p.reloading = false;
    p.reloadTimer = 0;
    p.fireTimer = 0;
    p.crouching = false;
    p.lastSeq = 0;
    p.serverWeaponLockUntil = Date.now() + 700;
    p.posHistory = [];
    if (isFirstRound) {
      p.money = getStartingMoney(room.mode);
      p.armor = room.mode === 'deathmatch' || room.mode === 'arms_race' ? 100 : 0;
      p.hasHelmet = room.mode === 'deathmatch' || room.mode === 'arms_race';
    }
    if (p.isBot && cfg.hasEconomy) {
      if (p.money >= 1000 && p.armor < 100) {
        p.money -= 1000;
        p.armor = 100;
        p.hasHelmet = true;
      } else if (p.money >= 650 && p.armor < 50) {
        p.money -= 650;
        p.armor = 100;
      }
      if (!p.ownedPrimary) {
        const buyW = chooseBotBuyWeapon(
          p.team,
          p.money,
          room.settings.botDifficulty || 'normal'
        );
        if (buyW) {
          const wDef = WEAPONS[buyW];
          if (wDef && p.money >= wDef.price) {
            p.money -= wDef.price;
            if (wDef.slot === 1) p.ownedPrimary = buyW;
            else if (wDef.slot === 2) p.secondaryWeaponId = buyW;
            p.weaponId = buyW;
          }
        }
      } else {
        p.weaponId = p.ownedPrimary;
      }
      if (p.team === 'CT' && !p.hasDefuseKit && p.money >= 1600) {
        p.money -= 400;
        p.hasDefuseKit = true;
      }
    }
    if (p.isBot) {
      const wDef = WEAPONS[p.weaponId];
      p.ammoInMag = wDef.magazineSize;
      p.ammoReserve = wDef.reserveAmmo;
      if (p.botAgent) {
        p.botAgent.path = [];
        p.botAgent.targetWaypointId = null;
        p.botAgent.spottedEnemyId = null;
        p.botAgent.stuckTime = 0;
        p.botAgent.lastX = sp.x;
        p.botAgent.lastZ = sp.z;
      }
    }
    if (cfg.hasBomb && p.team === 'T' && !p.isBot && !assignedBomb) {
      p.hasBomb = true;
      assignedBomb = true;
    }
  }

  if (cfg.hasBomb && !assignedBomb) {
    for (const p of room.players.values()) {
      if (p.team === 'T') {
        p.hasBomb = true;
        assignedBomb = true;
        break;
      }
    }
  }

  io.to(room.id).emit('round:reset', {
    scoreT: room.scoreT,
    scoreCT: room.scoreCT,
    roundNumber: room.roundNumber,
    phase: room.roundPhase,
    phaseTimeRemaining: room.phaseTimeRemaining,
  });
}

function endServerRound(
  room: ServerRoom,
  winner: Team,
  reason: 'elimination' | 'bomb_exploded' | 'bomb_defused' | 'time_expired',
  io: Server
) {
  if (room.roundPhase === 'round_end' || room.roundPhase === 'match_end') return;
  room.roundPhase = 'round_end';
  room.phaseTimeRemaining = 4.0;
  if (winner === 'T') room.scoreT += 1;
  else room.scoreCT += 1;

  const econ = calculateRoundEconomy(
    {
      winner,
      reason,
      loserLossStreak: winner === 'T' ? room.ctLossStreak : room.tLossStreak,
      bombPlanted: room.bombPlanted,
    },
    room.tLossStreak,
    room.ctLossStreak
  );
  room.tLossStreak = econ.nextTLossStreak;
  room.ctLossStreak = econ.nextCTLossStreak;

  for (const p of room.players.values()) {
    const bonus =
      p.team === winner ? econ.winnerReward : econ.loserReward + (p.team === 'T' ? econ.tBonusPlant : 0);
    p.money = clampMoney(p.money + bonus, room.mode);
  }

  io.to(room.id).emit('round:ended', {
    winner,
    reason,
    scoreT: room.scoreT,
    scoreCT: room.scoreCT,
    roundNumber: room.roundNumber,
  });
}

function finishServerMatch(room: ServerRoom, winner: Team | 'DRAW', io: Server) {
  if (room.roundPhase === 'match_end') return;
  room.roundPhase = 'match_end';
  room.status = 'lobby';

  const playersArr = Array.from(room.players.values());
  const tPlayers = playersArr.filter((p) => p.team === 'T');
  const ctPlayers = playersArr.filter((p) => p.team === 'CT');
  const avgMmrT = tPlayers.length ? tPlayers.reduce((s, p) => s + p.mmr, 0) / tPlayers.length : 1200;
  const avgMmrCT = ctPlayers.length ? ctPlayers.reduce((s, p) => s + p.mmr, 0) / ctPlayers.length : 1200;

  const matchId = room.matchInstanceId || `srv-${room.id}-${Date.now()}`;
  const resultsPayload: Record<
    string,
    {
      mmrDelta: number;
      premierDelta: number;
      newRank: CompetitiveRankId | null;
      rankTransition: 'promoted' | 'demoted' | 'calibrated' | 'unchanged';
      justCalibrated: boolean;
      calibrationPlayed: number;
      calibrationRequired: number;
      reward: number;
    }
  > = {};

  if (!db.settledMatchIds.includes(matchId)) {
    db.settledMatchIds.push(matchId);
    if (db.settledMatchIds.length > 500) db.settledMatchIds.shift();

    for (const p of playersArr) {
      if (p.isBot) continue;
      const acc = getOrCreateAccount(p.playerId, p.name);
      const isDraw = winner === 'DRAW';
      const won = winner === p.team;
      const abandoned = !p.connected;
      const teamAvg = p.team === 'T' ? avgMmrT : avgMmrCT;
      const oppAvg = p.team === 'T' ? avgMmrCT : avgMmrT;
      const scoreDiff = p.team === 'T' ? room.scoreT - room.scoreCT : room.scoreCT - room.scoreT;

      const prog = applyRankedMatchProgression({
        currentMmr: acc.profile.competitiveMmr,
        currentRank: acc.profile.competitiveRank,
        calibrationPlayed: acc.profile.calibrationPlayed,
        calibrationRequired: acc.profile.calibrationRequired,
        calibrationScores: acc.profile.calibrationScores,
        premierRating: acc.profile.premierRating,
        premierPeak: acc.profile.premierPeak,
        premierSeason: acc.profile.premierSeason,
        teamAvgMmr: teamAvg,
        opponentAvgMmr: oppAvg,
        won,
        isDraw,
        scoreDiff,
        maxRounds: room.settings.maxRounds,
        mode: room.mode,
        mapId: room.mapId,
        abandoned,
        kills: p.kills,
        deaths: p.deaths,
        assists: p.assists,
        mvpCount: won ? 1 : 0,
      });

      const reward = abandoned ? 0 : won ? 420 : isDraw ? 260 : 200;
      const xpGain = abandoned ? 0 : won ? 280 : 140;

      acc.profile.competitiveMmr = prog.competitiveMmr;
      acc.profile.competitiveRank = prog.competitiveRank;
      acc.profile.calibrationPlayed = prog.calibrationPlayed;
      acc.profile.calibrationRequired = prog.calibrationRequired;
      acc.profile.calibrationScores = prog.calibrationScores;
      acc.profile.calibrationEstimatedRank = prog.calibrationEstimatedRank;
      acc.profile.premierRating = prog.premierRating;
      acc.profile.premierPeak = prog.premierPeak;
      if (prog.premierHistoryEntry) {
        acc.profile.premierHistory = [prog.premierHistoryEntry, ...acc.profile.premierHistory].slice(0, 30);
      }

      acc.profile.xp += xpGain;
      acc.profile.level = 1 + Math.floor(acc.profile.xp / 1000);
      acc.profile.currency += reward;
      acc.profile.kills += p.kills;
      acc.profile.deaths += p.deaths;
      acc.profile.matchesPlayed += 1;
      if (won && !abandoned) {
        acc.profile.wins += 1;
        acc.profile.currentStreak += 1;
        acc.profile.bestStreak = Math.max(acc.profile.bestStreak, acc.profile.currentStreak);
      } else if (!isDraw) {
        acc.profile.losses += 1;
        acc.profile.currentStreak = 0;
      }

      const rec: MatchHistoryRecord = {
        id: `${matchId}-${p.playerId.slice(0, 6)}`,
        date: new Date().toISOString().slice(0, 16).replace('T', ' '),
        mode: room.mode,
        map: room.mapId,
        result: abandoned ? 'ABANDONED' : isDraw ? 'DRAW' : won ? 'WIN' : 'LOSS',
        scoreT: room.scoreT,
        scoreCT: room.scoreCT,
        kills: p.kills,
        deaths: p.deaths,
        assists: p.assists,
        mvpCount: won ? 1 : 0,
        mmrDelta: prog.mmrDelta,
        premierDelta: prog.premierDelta,
      };
      acc.matchHistory = [rec, ...acc.matchHistory].slice(0, 30);

      resultsPayload[p.id] = {
        mmrDelta: prog.mmrDelta,
        premierDelta: prog.premierDelta,
        newRank: prog.competitiveRank,
        rankTransition: prog.rankTransition,
        justCalibrated: prog.justCalibrated,
        calibrationPlayed: prog.calibrationPlayed,
        calibrationRequired: prog.calibrationRequired,
        reward,
      };
    }
    schedulePersist();
  }

  io.to(room.id).emit('match:ended', {
    winner,
    scoreT: room.scoreT,
    scoreCT: room.scoreCT,
    mode: room.mode,
    mapId: room.mapId,
    playerRewards: resultsPayload,
  });
  io.to(room.id).emit('room:state', serializeRoomState(room));
  io.emit('rooms:update', serializeRoomSummaries());
}

// =====================================================================
// SERVER STARTUP
// =====================================================================
async function startServer() {
  const app = express();
  app.use(express.json({ limit: '512kb' }));

  const httpServer = http.createServer(app);
  const io = new Server(httpServer, {
    cors: { origin: '*' },
    pingInterval: 5000,
    pingTimeout: 12000,
  });

  // === REST APIs ===
  app.get('/api/health', (_req, res) => {
    res.json({
      ok: true,
      rooms: rooms.size,
      queueSize: matchmakingQueue.size,
      accounts: Object.keys(db.accounts).length,
    });
  });

  app.get('/api/store/catalog', (_req, res) => {
    res.json({ items: STORE_CATALOG });
  });

  app.post('/api/profile/sync', (req, res) => {
    const body = req.body || {};
    const playerId = sanitizeId(body.playerId);
    const acc = getOrCreateAccount(playerId, typeof body.callsign === 'string' ? body.callsign : undefined);

    if (typeof body.callsign === 'string' && body.callsign.trim().length > 0) {
      acc.profile.callsign = body.callsign.trim().slice(0, 20);
    }
    if (typeof body.avatarId === 'string' && /^[a-z0-9_-]{2,24}$/i.test(body.avatarId)) {
      acc.profile.avatarId = body.avatarId;
    }
    if (body.region && ['NA-East', 'EU-West', 'Asia-Pacific', 'Global'].includes(body.region)) {
      acc.profile.region = body.region;
    }
    schedulePersist();
    res.json(acc);
  });

  app.post('/api/store/buy', (req, res) => {
    const body = req.body || {};
    const playerId = sanitizeId(body.playerId);
    const itemId = String(body.itemId || '');
    const condition = (SKIN_CONDITIONS.includes(body.condition) ? body.condition : 'Field-Tested') as SkinCondition;

    const item = getStoreItemById(itemId);
    if (!item) {
      return res.status(404).json({ error: 'Item not found in catalog.' });
    }
    const acc = getOrCreateAccount(playerId);
    const price = getConditionPrice(item.basePrice, condition);
    if (acc.profile.currency < price) {
      return res.status(400).json({ error: 'Insufficient credits.' });
    }

    acc.profile.currency -= price;
    const [bMin, bMax] = getConditionFloatBounds(condition);
    const iMin = item.minFloat ?? 0.0;
    const iMax = item.maxFloat ?? 0.96;
    const effectiveMin = Math.max(bMin, Math.min(iMax - 0.01, iMin));
    const effectiveMax = Math.max(effectiveMin + 0.01, Math.min(bMax, iMax));
    const owned: OwnedCosmeticItem = {
      instanceId: `own-${Date.now()}-${crypto.randomBytes(3).toString('hex')}`,
      itemId: item.id,
      condition,
      floatValue: Number((effectiveMin + secureRandom() * (effectiveMax - effectiveMin)).toFixed(4)),
      acquiredAt: new Date().toISOString(),
    };
    acc.ownedItems.unshift(owned);

    if (item.itemType === 'skin' && item.weaponId) {
      acc.equippedSkins[item.weaponId] = item.id;
      if (item.weaponId === 'tactical_knife' || item.weaponId === 'karambit') {
        acc.profile.equippedKnifeId = item.weaponId;
      }
    } else if (item.itemType === 'gloves') {
      acc.equippedGloves = item.id;
    } else if (item.itemType === 'sticker') {
      acc.equippedSticker = item.id;
    }

    const record: PurchaseRecord = {
      id: `pur-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
      date: new Date().toISOString().slice(0, 16).replace('T', ' '),
      type: 'BUY',
      itemName: item.name,
      condition,
      amount: -price,
      balanceAfter: acc.profile.currency,
    };
    acc.purchaseHistory = [record, ...acc.purchaseHistory].slice(0, 50);
    schedulePersist();
    return res.json(acc);
  });

  app.post('/api/store/sell', (req, res) => {
    const body = req.body || {};
    const playerId = sanitizeId(body.playerId);
    const instanceId = String(body.instanceId || '');
    const acc = getOrCreateAccount(playerId);

    const idx = acc.ownedItems.findIndex((o) => o.instanceId === instanceId);
    if (idx === -1) {
      return res.status(404).json({ error: 'Owned item not found.' });
    }
    const owned = acc.ownedItems[idx];
    const item = getStoreItemById(owned.itemId);
    if (!item || item.basePrice <= 0) {
      return res.status(400).json({ error: 'Standard issue items cannot be sold.' });
    }

    const refund = getSellBackPrice(item.basePrice, owned.condition);
    acc.ownedItems.splice(idx, 1);
    acc.profile.currency += refund;

    const stillOwnsSameId = acc.ownedItems.some((o) => o.itemId === item.id);
    if (!stillOwnsSameId) {
      if (item.itemType === 'skin' && item.weaponId && acc.equippedSkins[item.weaponId] === item.id) {
        acc.equippedSkins[item.weaponId] = `${item.weaponId}_standard`;
      } else if (item.itemType === 'gloves' && acc.equippedGloves === item.id) {
        acc.equippedGloves = 'gloves_standard';
      } else if (item.itemType === 'sticker' && acc.equippedSticker === item.id) {
        acc.equippedSticker = 'sticker_none';
      }
    }

    const record: PurchaseRecord = {
      id: `sell-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
      date: new Date().toISOString().slice(0, 16).replace('T', ' '),
      type: 'SELL',
      itemName: item.name,
      condition: owned.condition,
      amount: refund,
      balanceAfter: acc.profile.currency,
    };
    acc.purchaseHistory = [record, ...acc.purchaseHistory].slice(0, 50);
    schedulePersist();
    return res.json(acc);
  });

  app.post('/api/store/equip', (req, res) => {
    const body = req.body || {};
    const playerId = sanitizeId(body.playerId);
    const itemId = String(body.itemId || '');
    const item = getStoreItemById(itemId);
    if (!item) return res.status(404).json({ error: 'Item not found.' });

    const acc = getOrCreateAccount(playerId);
    const owns = item.basePrice === 0 || acc.ownedItems.some((o) => o.itemId === item.id);
    if (!owns) return res.status(403).json({ error: 'Item not owned.' });

    if (item.itemType === 'skin' && item.weaponId) {
      acc.equippedSkins[item.weaponId] = item.id;
      if (item.weaponId === 'tactical_knife' || item.weaponId === 'karambit') {
        acc.profile.equippedKnifeId = item.weaponId;
      }
    } else if (item.itemType === 'gloves') {
      acc.equippedGloves = item.id;
    } else if (item.itemType === 'sticker') {
      acc.equippedSticker = item.id;
    }
    schedulePersist();
    return res.json(acc);
  });

  app.post('/api/store/favorite', (req, res) => {
    const body = req.body || {};
    const playerId = sanitizeId(body.playerId);
    const itemId = String(body.itemId || '');
    const acc = getOrCreateAccount(playerId);
    if (acc.favoriteItemIds.includes(itemId)) {
      acc.favoriteItemIds = acc.favoriteItemIds.filter((id) => id !== itemId);
    } else {
      acc.favoriteItemIds.push(itemId);
    }
    schedulePersist();
    return res.json({ favoriteItemIds: acc.favoriteItemIds });
  });

  // === CASE ECONOMY & CSPRNG UNBOXING APIS ===
  function checkIdempotency(key: unknown) {
    if (typeof key !== 'string' || !/^[a-zA-Z0-9_-]{6,64}$/.test(key)) return null;
    return db.processedIdempotency[key]?.response ?? null;
  }

  function recordIdempotency(key: unknown, response: unknown) {
    if (typeof key !== 'string' || !/^[a-zA-Z0-9_-]{6,64}$/.test(key)) return;
    db.processedIdempotency[key] = { at: Date.now(), response };
    const keys = Object.keys(db.processedIdempotency);
    if (keys.length > 220) {
      keys
        .sort((a, b) => db.processedIdempotency[a].at - db.processedIdempotency[b].at)
        .slice(0, keys.length - 200)
        .forEach((k) => delete db.processedIdempotency[k]);
    }
  }

  app.get('/api/cases/catalog', (_req, res) => {
    res.json({
      cases: CASES_CATALOG,
      keyPrice: CASE_KEY_PRICE,
      tierOdds: CASE_TIER_ODDS,
    });
  });

  app.post('/api/cases/buy-case', (req, res) => {
    const body = req.body || {};
    const cached = checkIdempotency(body.idempotencyKey);
    if (cached) return res.json(cached);

    const playerId = sanitizeId(body.playerId);
    const caseDef = getCaseById(String(body.caseId || ''));
    if (!caseDef) return res.status(404).json({ error: 'Case not found.' });
    const qty = Math.max(1, Math.min(10, Math.round(Number(body.quantity) || 1)));

    const acc = getOrCreateAccount(playerId);
    const totalCost = caseDef.casePrice * qty;
    if (acc.profile.currency < totalCost) {
      return res.status(400).json({ error: 'Insufficient credits for case purchase.' });
    }

    acc.profile.currency -= totalCost;
    acc.profile.ownedCases[caseDef.id] = (acc.profile.ownedCases[caseDef.id] || 0) + qty;
    acc.purchaseHistory = [
      {
        id: `casebuy-${Date.now()}-${crypto.randomBytes(2).toString('hex')}`,
        date: new Date().toISOString().slice(0, 16).replace('T', ' '),
        type: 'BUY' as const,
        itemName: `${caseDef.name} x${qty}`,
        amount: -totalCost,
        balanceAfter: acc.profile.currency,
      },
      ...acc.purchaseHistory,
    ].slice(0, 50);

    const payload = { account: acc };
    recordIdempotency(body.idempotencyKey, payload);
    schedulePersist();
    return res.json(payload);
  });

  app.post('/api/cases/buy-key', (req, res) => {
    const body = req.body || {};
    const cached = checkIdempotency(body.idempotencyKey);
    if (cached) return res.json(cached);

    const playerId = sanitizeId(body.playerId);
    const qty = Math.max(1, Math.min(10, Math.round(Number(body.quantity) || 1)));
    const acc = getOrCreateAccount(playerId);
    const totalCost = CASE_KEY_PRICE * qty;
    if (acc.profile.currency < totalCost) {
      return res.status(400).json({ error: 'Insufficient credits for decryption key.' });
    }

    acc.profile.currency -= totalCost;
    acc.profile.ownedKeys = (acc.profile.ownedKeys || 0) + qty;
    acc.purchaseHistory = [
      {
        id: `keybuy-${Date.now()}-${crypto.randomBytes(2).toString('hex')}`,
        date: new Date().toISOString().slice(0, 16).replace('T', ' '),
        type: 'BUY' as const,
        itemName: `Ordnance Key x${qty}`,
        amount: -totalCost,
        balanceAfter: acc.profile.currency,
      },
      ...acc.purchaseHistory,
    ].slice(0, 50);

    const payload = { account: acc };
    recordIdempotency(body.idempotencyKey, payload);
    schedulePersist();
    return res.json(payload);
  });

  app.post('/api/cases/open', (req, res) => {
    const body = req.body || {};
    const cached = checkIdempotency(body.idempotencyKey);
    if (cached) return res.json(cached);

    const playerId = sanitizeId(body.playerId);
    const caseDef = getCaseById(String(body.caseId || ''));
    if (!caseDef) return res.status(404).json({ error: 'Case not found.' });

    const acc = getOrCreateAccount(playerId);
    const ownedCount = acc.profile.ownedCases[caseDef.id] || 0;
    if (ownedCount < 1) {
      return res.status(400).json({ error: 'You do not own this case.' });
    }
    if ((acc.profile.ownedKeys || 0) < 1) {
      return res.status(400).json({ error: 'Decryption key required to open this case.' });
    }

    acc.profile.ownedCases[caseDef.id] = ownedCount - 1;
    acc.profile.ownedKeys -= 1;

    const outcome = resolveCaseRoll(caseDef, secureRandom);
    const item = getStoreItemById(outcome.itemId);
    if (!item) {
      return res.status(500).json({ error: 'Case drop table referenced missing item.' });
    }

    const instanceId = `own-${Date.now()}-${crypto.randomBytes(3).toString('hex')}`;
    const owned: OwnedCosmeticItem = {
      instanceId,
      itemId: item.id,
      condition: outcome.condition,
      floatValue: outcome.floatValue,
      acquiredAt: new Date().toISOString(),
      sourceCaseId: caseDef.id,
    };
    acc.ownedItems.unshift(owned);

    const historyRec: CaseHistoryRecord = {
      id: `ch-${Date.now()}-${crypto.randomBytes(2).toString('hex')}`,
      date: new Date().toISOString().slice(0, 16).replace('T', ' '),
      caseId: caseDef.id,
      caseName: caseDef.name,
      itemId: item.id,
      itemName: item.name,
      rarity: outcome.tier as CaseTierRarity,
      condition: outcome.condition,
      floatValue: outcome.floatValue,
    };
    acc.profile.caseHistory = [historyRec, ...(acc.profile.caseHistory || [])].slice(0, 60);

    acc.purchaseHistory = [
      {
        id: `unbox-${Date.now()}-${crypto.randomBytes(2).toString('hex')}`,
        date: new Date().toISOString().slice(0, 16).replace('T', ' '),
        type: 'CASE_OPEN' as const,
        itemName: `${caseDef.name} → ${item.name}`,
        condition: outcome.condition,
        amount: 0,
        balanceAfter: acc.profile.currency,
      },
      ...acc.purchaseHistory,
    ].slice(0, 50);

    const payload = {
      account: acc,
      result: {
        caseId: caseDef.id,
        caseName: caseDef.name,
        item,
        condition: outcome.condition,
        floatValue: outcome.floatValue,
        tier: outcome.tier,
        reelItems: outcome.reelItems,
        winnerReelIndex: outcome.winnerReelIndex,
        instanceId,
      },
    };
    recordIdempotency(body.idempotencyKey, payload);
    schedulePersist();
    return res.json(payload);
  });

  app.post('/api/account/equip-agent', (req, res) => {
    const body = req.body || {};
    const playerId = sanitizeId(body.playerId);
    const agentId = String(body.agentId || '') as AgentId;
    const preset = AGENT_PRESETS.find((a) => a.id === agentId);
    if (!preset) {
      return res.status(404).json({ error: 'Operative preset not found.' });
    }
    const acc = getOrCreateAccount(playerId);
    if (preset.team === 'CT') {
      acc.profile.equippedAgentCT = preset.id;
    } else {
      acc.profile.equippedAgentT = preset.id;
    }
    schedulePersist();
    return res.json(acc);
  });

  // One-time match token for offline/solo matches (only awards XP/Credits/Stats, NEVER ranked MMR)
  app.post('/api/match/token', (req, res) => {
    const body = req.body || {};
    const playerId = sanitizeId(body.playerId);
    const mode = (body.mode || 'practice') as GameModeId;
    const mapId = (body.mapId || 'desert_strike') as MapId;
    const token = crypto.randomBytes(16).toString('hex');
    db.issuedTokens[token] = { playerId, mode, mapId, createdAt: Date.now() };
    // Prune stale tokens > 2h
    const cutoff = Date.now() - 2 * 3600 * 1000;
    for (const [k, v] of Object.entries(db.issuedTokens)) {
      if (v.createdAt < cutoff) delete db.issuedTokens[k];
    }
    schedulePersist();
    res.json({ token });
  });

  app.post('/api/match/settle', (req, res) => {
    const body = req.body || {};
    const token = String(body.token || '');
    const issued = db.issuedTokens[token];
    if (!issued) {
      return res.status(403).json({ error: 'Invalid or already settled match token.' });
    }
    delete db.issuedTokens[token];

    const acc = getOrCreateAccount(issued.playerId);
    const kills = Math.max(0, Math.min(200, Math.round(Number(body.kills) || 0)));
    const deaths = Math.max(0, Math.min(200, Math.round(Number(body.deaths) || 0)));
    const assists = Math.max(0, Math.min(200, Math.round(Number(body.assists) || 0)));
    const headshots = Math.max(0, Math.min(kills, Math.round(Number(body.headshots) || 0)));
    const scoreT = Math.max(0, Math.min(60, Math.round(Number(body.scoreT) || 0)));
    const scoreCT = Math.max(0, Math.min(60, Math.round(Number(body.scoreCT) || 0)));
    const won = Boolean(body.won);
    const isDraw = Boolean(body.isDraw);

    const reward = won ? 350 : isDraw ? 220 : 175;
    const xpGain = won ? 240 : 120;

    acc.profile.xp += xpGain;
    acc.profile.level = 1 + Math.floor(acc.profile.xp / 1000);
    acc.profile.currency += reward;
    acc.profile.kills += kills;
    acc.profile.deaths += deaths;
    acc.profile.headshots += headshots;
    acc.profile.matchesPlayed += 1;
    if (won) {
      acc.profile.wins += 1;
      acc.profile.currentStreak += 1;
      acc.profile.bestStreak = Math.max(acc.profile.bestStreak, acc.profile.currentStreak);
    } else if (!isDraw) {
      acc.profile.losses += 1;
      acc.profile.currentStreak = 0;
    }

    const rec: MatchHistoryRecord = {
      id: `mh-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
      date: new Date().toISOString().slice(0, 16).replace('T', ' '),
      mode: issued.mode,
      map: issued.mapId,
      result: isDraw ? 'DRAW' : won ? 'WIN' : 'LOSS',
      scoreT,
      scoreCT,
      kills,
      deaths,
      assists,
      mvpCount: won ? 1 : 0,
    };
    acc.matchHistory = [rec, ...acc.matchHistory].slice(0, 30);
    schedulePersist();
    return res.json(acc);
  });

  app.get('/api/errors', (_req, res) => {
    res.json({ logs: db.errorLogs });
  });

  app.post('/api/errors', (req, res) => {
    const body = req.body || {};
    recordErrorLog(
      body.source === 'webgl' || body.source === 'network' ? body.source : 'client',
      String(body.message || 'Unknown client error'),
      typeof body.stack === 'string' ? body.stack : undefined
    );
    res.json({ ok: true });
  });

  // ===================================================================
  // SOCKET.IO HANDLERS
  // ===================================================================
  function buildResyncPayload(room: ServerRoom, localSocketId: string) {
    return {
      roomId: room.id,
      mode: room.mode,
      mapId: room.mapId,
      hostId: room.hostId,
      fillBots: room.settings.fillBots,
      botDifficulty: room.settings.botDifficulty,
      localPlayerId: localSocketId,
      roundState: {
        scoreT: room.scoreT,
        scoreCT: room.scoreCT,
        roundNumber: room.roundNumber,
        phase: room.roundPhase,
        phaseTimeRemaining: room.phaseTimeRemaining,
        bombPlanted: room.bombPlanted,
        bombTimer: room.bombTimer,
        bombSite: room.bombSite,
        bombPos: room.bombPos,
        droppedBombPos: room.droppedBombPos,
      },
      players: Array.from(room.players.values()).map((p) => ({
        id: p.id,
        playerId: p.playerId,
        name: p.name,
        avatarId: p.avatarId,
        level: p.level,
        rank: p.rank,
        premierRating: p.premierRating,
        team: p.team,
        ready: p.ready,
        connected: p.connected,
        kills: p.kills,
        deaths: p.deaths,
        assists: p.assists,
        ping: p.ping,
        agentId: p.agentId,
        isBot: Boolean(p.isBot),
        x: p.x,
        y: p.y,
        z: p.z,
        yaw: p.yaw,
        pitch: p.pitch,
        hp: p.hp,
        armor: p.armor,
        hasHelmet: p.hasHelmet,
        hasDefuseKit: p.hasDefuseKit,
        hasBomb: p.hasBomb,
        money: p.money,
        alive: p.alive,
        weaponId: p.weaponId,
        ownedPrimary: p.ownedPrimary || null,
        secondaryWeaponId: p.secondaryWeaponId || (p.team === 'T' ? 'glock18' : 'usps'),
        crouching: p.crouching,
        reloading: Boolean(p.reloading),
      })),
    };
  }

  function evictPlayerDuplicates(room: ServerRoom, playerId: string, newSocketId: string) {
    const remaining = dedupeRoomPlayersByPlayerId(
      Array.from(room.players.values()),
      playerId,
      newSocketId
    );
    const keepIds = new Set(remaining.map((r) => r.id));
    for (const [sid] of room.players.entries()) {
      if (!keepIds.has(sid)) {
        room.players.delete(sid);
        socketToRoom.delete(sid);
        io.sockets.sockets.get(sid)?.leave(room.id);
      }
    }
  }

  io.on('connection', (socket) => {
    socket.on('player:identify', (params: { playerId?: string; callsign?: string }) => {
      const pid = sanitizeId(params?.playerId || socket.id);
      const acc = getOrCreateAccount(pid, params?.callsign);
      socketIdentity.set(socket.id, { playerId: pid });

      // Check reconnect recovery for disconnected seat in an active room
      for (const room of rooms.values()) {
        for (const [oldSockId, p] of room.players.entries()) {
          if (p.playerId === pid && (!p.connected || oldSockId === socket.id)) {
            room.players.delete(oldSockId);
            socketToRoom.delete(oldSockId);
            p.id = socket.id;
            p.connected = true;
            p.disconnectedAt = undefined;
            evictPlayerDuplicates(room, pid, socket.id);
            room.players.set(socket.id, p);
            socketToRoom.set(socket.id, room.id);
            if (room.hostId === oldSockId) room.hostId = socket.id;
            socket.join(room.id);
            socket.emit('room:state', serializeRoomState(room));
            if (room.status === 'playing') {
              const resync = buildResyncPayload(room, socket.id);
              socket.emit('match:resync', resync);
            }
            io.to(room.id).emit('room:state', serializeRoomState(room));
            return;
          }
        }
      }

      socket.emit('player:identified', { playerId: acc.profile.playerId });
    });

    socket.on('room:rejoin', (params: { roomId?: string; playerId?: string }) => {
      const pid = sanitizeId(params?.playerId || socketIdentity.get(socket.id)?.playerId || socket.id);
      const room = params?.roomId ? rooms.get(params.roomId) : undefined;
      if (!room) {
        socket.emit('room:error', { message: 'Match room expired.' });
        return;
      }
      for (const [oldSockId, p] of room.players.entries()) {
        if (p.playerId === pid) {
          room.players.delete(oldSockId);
          socketToRoom.delete(oldSockId);
          p.id = socket.id;
          p.connected = true;
          p.disconnectedAt = undefined;
          room.players.set(socket.id, p);
          socketToRoom.set(socket.id, room.id);
          if (room.hostId === oldSockId) room.hostId = socket.id;
          socket.join(room.id);
          socket.emit('room:state', serializeRoomState(room));
          if (room.status === 'playing') {
            socket.emit('match:resync', buildResyncPayload(room, socket.id));
          }
          io.to(room.id).emit('room:state', serializeRoomState(room));
          return;
        }
      }
    });

    socket.on('net:ping', (payload: { clientTs: number }) => {
      socket.emit('net:pong', {
        clientTs: Number(payload?.clientTs) || Date.now(),
        serverTs: Date.now(),
      });
    });

    socket.on('net:rtt', (payload: { pingMs: number }) => {
      const roomId = socketToRoom.get(socket.id);
      const room = roomId ? rooms.get(roomId) : undefined;
      const p = room?.players.get(socket.id);
      if (p) {
        p.ping = Math.max(1, Math.min(999, Math.round(Number(payload?.pingMs) || 20)));
      }
    });

    socket.on('rooms:list', () => {
      socket.emit('rooms:update', serializeRoomSummaries());
    });

    socket.on(
      'room:create',
      (params: {
        name: string;
        mode: GameModeId;
        mapId: MapId;
        playerName: string;
        playerId?: string;
        isPrivate: boolean;
        region?: ServerRegion;
      }) => {
        matchmakingQueue.delete(socket.id);
        leaveCurrentRoom(socket.id, true);
        const pid = sanitizeId(params?.playerId || socketIdentity.get(socket.id)?.playerId || socket.id);
        socketIdentity.set(socket.id, { playerId: pid });

        const roomId = `RM-${Math.random().toString(36).slice(2, 7).toUpperCase()}`;
        const inviteCode = generateInviteCode();
        const mode: GameModeId = params.mode || 'competitive';
        const cfg = getModeConfig(mode);
        const room: ServerRoom = {
          id: roomId,
          inviteCode,
          name: (params.name || 'Tactical Lobby').slice(0, 32),
          mode,
          mapId: params.mapId && MAPS[params.mapId] ? params.mapId : 'desert_strike',
          region: params.region || 'Global',
          hostId: socket.id,
          isPrivate: Boolean(params.isPrivate),
          status: 'lobby',
          matchInstanceId: `srv-${roomId}-init`,
          seenActionIds: new Set(),
          seenActionQueue: [],
          tickRateHz: 20,
          serverResponseMs: 2,
          lastTickAt: Date.now(),
          settings: {
            maxRounds: cfg.maxRounds,
            friendlyFire: false,
            fillBots: false,
            botDifficulty: 'normal',
          },
          scoreT: 0,
          scoreCT: 0,
          roundNumber: 1,
          roundPhase: 'freeze',
          phaseTimeRemaining: cfg.freezeTime,
          tLossStreak: 0,
          ctLossStreak: 0,
          bombPlanted: false,
          bombSite: null,
          bombPos: null,
          droppedBombPos: null,
          bombTimer: 40,
          snapshotSeq: 0,
          players: new Map(),
        };

        const player = createServerPlayerFromIdentity(socket.id, pid, 'CT', params.playerName);
        room.players.set(socket.id, player);
        rooms.set(roomId, room);
        socketToRoom.set(socket.id, roomId);
        socket.join(roomId);

        io.to(roomId).emit('room:state', serializeRoomState(room));
        io.emit('rooms:update', serializeRoomSummaries());
      }
    );

    socket.on(
      'room:join',
      (params: { roomId: string; playerName: string; playerId?: string }) => {
        const needle = String(params?.roomId || '').trim().toUpperCase();
        let room = rooms.get(params?.roomId) || rooms.get(needle);
        if (!room) {
          for (const candidate of rooms.values()) {
            if (candidate.inviteCode === needle) {
              room = candidate;
              break;
            }
          }
        }
        if (!room) {
          socket.emit('room:error', { message: 'Room or invite code not found.' });
          return;
        }
        const cfg = getModeConfig(room.mode);
        const pid = sanitizeId(params?.playerId || socketIdentity.get(socket.id)?.playerId || socket.id);
        socketIdentity.set(socket.id, { playerId: pid });

        // Check if this player already has a seat in this room (deduplicate before capacity check)
        const existingEntry = Array.from(room.players.entries()).find(([, pl]) => pl.playerId === pid);
        if (!existingEntry && room.players.size >= cfg.teamSize * 2) {
          socket.emit('room:error', { message: 'Room is full.' });
          return;
        }

        matchmakingQueue.delete(socket.id);
        leaveCurrentRoom(socket.id, true);

        if (existingEntry) {
          const [oldSid, existing] = existingEntry;
          evictPlayerDuplicates(room, pid, socket.id);
          existing.id = socket.id;
          existing.connected = true;
          existing.disconnectedAt = undefined;
          existing.name = (params.playerName || existing.name).slice(0, 20);
          if (room.hostId === oldSid) room.hostId = socket.id;
          room.players.set(socket.id, existing);
        } else {
          let tCount = 0;
          let ctCount = 0;
          for (const p of room.players.values()) {
            if (p.team === 'T') tCount++;
            else ctCount++;
          }
          const team: Team = tCount <= ctCount ? 'T' : 'CT';
          const player = createServerPlayerFromIdentity(socket.id, pid, team, params.playerName);
          room.players.set(socket.id, player);
        }

        socketToRoom.set(socket.id, room.id);
        socket.join(room.id);

        io.to(room.id).emit('room:state', serializeRoomState(room));
        io.emit('rooms:update', serializeRoomSummaries());

        if (room.status === 'playing') {
          socket.emit('match:resync', buildResyncPayload(room, socket.id));
        }
      }
    );

    socket.on('room:toggleReady', () => {
      const roomId = socketToRoom.get(socket.id);
      const room = roomId ? rooms.get(roomId) : undefined;
      const p = room?.players.get(socket.id);
      if (!room || !p) return;
      p.ready = !p.ready;
      io.to(roomId!).emit('room:state', serializeRoomState(room));
    });

    socket.on('room:switchTeam', (params: { team: Team }) => {
      const roomId = socketToRoom.get(socket.id);
      const room = roomId ? rooms.get(roomId) : undefined;
      const p = room?.players.get(socket.id);
      if (!room || !p || room.status === 'playing') return;
      const targetTeam: Team = params.team === 'T' ? 'T' : 'CT';
      const cfg = getModeConfig(room.mode);
      const count = Array.from(room.players.values()).filter((x) => x.team === targetTeam).length;
      if (count >= cfg.teamSize) return;
      p.team = targetTeam;
      const pAcc = getOrCreateAccount(p.playerId, p.name);
      p.agentId = targetTeam === 'T' ? pAcc.profile.equippedAgentT : pAcc.profile.equippedAgentCT;
      p.weaponId = targetTeam === 'T' ? 'glock18' : 'usps';
      io.to(roomId!).emit('room:state', serializeRoomState(room));
    });

    socket.on('room:voteMap', (params: { mapId: MapId }) => {
      const roomId = socketToRoom.get(socket.id);
      const room = roomId ? rooms.get(roomId) : undefined;
      const p = room?.players.get(socket.id);
      if (!room || !p || room.status === 'playing') return;
      if (!MAPS[params?.mapId]) return;
      p.mapVote = params.mapId;

      // Recalculate majority map vote
      const counts: Record<MapId, number> = {
        desert_strike: 0,
        urban_mirage: 0,
        industrial_factory: 0,
      };
      for (const pl of room.players.values()) {
        if (pl.mapVote) counts[pl.mapVote] += 1;
      }
      let topMap = room.mapId;
      let topVotes = -1;
      for (const [mid, v] of Object.entries(counts) as Array<[MapId, number]>) {
        if (v > topVotes) {
          topVotes = v;
          topMap = mid;
        }
      }
      if (topVotes > 0) room.mapId = topMap;
      io.to(roomId!).emit('room:state', serializeRoomState(room));
      io.emit('rooms:update', serializeRoomSummaries());
    });

    socket.on('room:updateSettings', (params: Partial<RoomMatchSettings> & { mapId?: MapId }) => {
      const roomId = socketToRoom.get(socket.id);
      const room = roomId ? rooms.get(roomId) : undefined;
      if (!room || room.hostId !== socket.id || room.status === 'playing') return;
      if (params.mapId && MAPS[params.mapId]) room.mapId = params.mapId;
      if (typeof params.maxRounds === 'number') {
        room.settings.maxRounds = Math.max(4, Math.min(30, Math.round(params.maxRounds)));
      }
      if (typeof params.friendlyFire === 'boolean') room.settings.friendlyFire = params.friendlyFire;
      if (typeof params.fillBots === 'boolean') room.settings.fillBots = params.fillBots;
      if (params.botDifficulty && ['easy', 'normal', 'hard'].includes(params.botDifficulty)) {
        room.settings.botDifficulty = params.botDifficulty;
      }
      io.to(roomId!).emit('room:state', serializeRoomState(room));
      io.emit('rooms:update', serializeRoomSummaries());
    });

    socket.on('room:start', () => {
      const roomId = socketToRoom.get(socket.id);
      const room = roomId ? rooms.get(roomId) : undefined;
      if (!room || room.hostId !== socket.id) return;

      // Clear any leftover server bots from an earlier match in this room
      for (const [pid, pl] of room.players.entries()) {
        if (pl.isBot) room.players.delete(pid);
      }

      if (room.settings.fillBots) {
        const cfg = getModeConfig(room.mode);
        const perTeamCap = Math.min(5, cfg.teamSize);
        let tCount = 0;
        let ctCount = 0;
        for (const pl of room.players.values()) {
          if (pl.team === 'T') tCount++;
          else ctCount++;
        }
        const botNamesT = ['Viper', 'Kodiak', 'Raptor', 'Nomad', 'Jackal'];
        const botNamesCT = ['Atlas', 'Falcon', 'Sentinel', 'Specter', 'Aegis'];
        for (let i = tCount; i < perTeamCap; i++) {
          const bid = `srv-bot-t-${i}`;
          room.players.set(
            bid,
            createServerBotPlayer(bid, `[BOT] ${botNamesT[i % botNamesT.length]}`, 'T', room.mapId, room.mode)
          );
        }
        for (let i = ctCount; i < perTeamCap; i++) {
          const bid = `srv-bot-ct-${i}`;
          room.players.set(
            bid,
            createServerBotPlayer(bid, `[BOT] ${botNamesCT[i % botNamesCT.length]}`, 'CT', room.mapId, room.mode)
          );
        }
      }

      room.status = 'playing';
      room.matchInstanceId = `srv-${room.id}-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
      room.seenActionIds.clear();
      room.seenActionQueue = [];
      room.scoreT = 0;
      room.scoreCT = 0;
      room.roundNumber = 1;
      room.tLossStreak = 0;
      room.ctLossStreak = 0;
      for (const p of room.players.values()) {
        p.kills = 0;
        p.deaths = 0;
        p.assists = 0;
        p.score = 0;
        p.ownedPrimary = room.mode === 'deathmatch' ? (p.team === 'T' ? 'ak47' : 'm4a4') : null;
        p.secondaryWeaponId = p.team === 'T' ? 'glock18' : 'usps';
        p.weaponId = p.ownedPrimary || p.secondaryWeaponId;
      }
      resetServerRound(room, io, true);

      io.to(roomId!).emit('room:state', serializeRoomState(room));
      io.to(roomId!).emit('match:started', {
        mode: room.mode,
        mapId: room.mapId,
        seed: Date.now(),
        hostId: room.hostId,
        fillBots: room.settings.fillBots,
        botDifficulty: room.settings.botDifficulty,
        players: serializeRoomState(room).players,
        roundState: {
          scoreT: room.scoreT,
          scoreCT: room.scoreCT,
          roundNumber: room.roundNumber,
          phase: room.roundPhase,
          phaseTimeRemaining: room.phaseTimeRemaining,
        },
      });
      io.emit('rooms:update', serializeRoomSummaries());
    });

    socket.on('room:leave', () => {
      leaveCurrentRoom(socket.id, true);
    });

    // === MATCHMAKING QUEUE ===
    socket.on('matchmaking:join', (params: { mode?: GameModeId; region?: ServerRegion; playerId?: string; playerName?: string }) => {
      leaveCurrentRoom(socket.id, true);
      const pid = sanitizeId(params?.playerId || socketIdentity.get(socket.id)?.playerId || socket.id);
      socketIdentity.set(socket.id, { playerId: pid });
      const acc = getOrCreateAccount(pid, params?.playerName);
      const mode: GameModeId = params?.mode || 'competitive';
      const region: ServerRegion = params?.region || acc.profile.region || 'Global';

      matchmakingQueue.set(socket.id, {
        socketId: socket.id,
        playerId: acc.profile.playerId,
        name: (params?.playerName || acc.profile.callsign).slice(0, 20),
        avatarId: acc.profile.avatarId,
        level: acc.profile.level,
        mmr: acc.profile.competitiveMmr,
        rank: acc.profile.competitiveRank,
        premierRating: acc.profile.premierRating,
        mode,
        region,
        joinedAtMs: Date.now(),
      });

      socket.emit('matchmaking:status', {
        queued: true,
        mode,
        region,
        waitSeconds: 0,
        currentTolerance: getMatchmakingMmrTolerance(0),
        playersInQueue: matchmakingQueue.size,
      });
    });

    socket.on('matchmaking:leave', () => {
      matchmakingQueue.delete(socket.id);
      socket.emit('matchmaking:status', {
        queued: false,
        mode: 'competitive',
        region: 'Global',
        waitSeconds: 0,
        currentTolerance: 150,
        playersInQueue: matchmakingQueue.size,
      });
    });

    // === AUTHORITATIVE IN-MATCH INPUTS & HIT VALIDATION ===
    socket.on('player:state', (state) => {
      const roomId = socketToRoom.get(socket.id);
      const room = roomId ? rooms.get(roomId) : undefined;
      const p = room?.players.get(socket.id);
      if (!room || !p || room.status !== 'playing') return;

      // Discard stale packets emitted before the current round reset or out-of-order seq
      if (typeof state.roundNumber === 'number' && state.roundNumber !== room.roundNumber) {
        return;
      }
      if (typeof state.seq === 'number' && p.lastSeq > 0 && state.seq < p.lastSeq) {
        return;
      }

      const nx = Number(state.x);
      const ny = Number(state.y);
      const nz = Number(state.z);
      if (!Number.isFinite(nx) || !Number.isFinite(ny) || !Number.isFinite(nz)) return;

      // Basic server speed/bounds sanity clamp
      const map = MAPS[room.mapId];
      const clampedX = Math.max(map.bounds.minX, Math.min(map.bounds.maxX, nx));
      const clampedZ = Math.max(map.bounds.minZ, Math.min(map.bounds.maxZ, nz));
      const clampedY = Math.max(-2, Math.min(18, ny));

      const jumpDist = Math.hypot(clampedX - p.x, clampedZ - p.z);
      if (jumpDist <= 22 || !p.alive) {
        p.x = clampedX;
        p.y = clampedY;
        p.z = clampedZ;
      }

      const now = Date.now();
      p.yaw = Number.isFinite(Number(state.yaw)) ? Number(state.yaw) : p.yaw;
      p.pitch = Number.isFinite(Number(state.pitch)) ? Math.max(-1.5, Math.min(1.5, Number(state.pitch))) : p.pitch;
      if (
        typeof state.weaponId === 'string' &&
        WEAPONS[state.weaponId as WeaponId] &&
        now >= (p.serverWeaponLockUntil || 0)
      ) {
        const reqW = state.weaponId as WeaponId;
        if (
          reqW === p.ownedPrimary ||
          reqW === p.secondaryWeaponId ||
          reqW === 'tactical_knife' ||
          reqW === 'karambit' ||
          reqW === p.weaponId
        ) {
          p.weaponId = reqW;
        }
      }
      p.crouching = Boolean(state.crouching);
      p.reloading = Boolean(state.reloading);
      if (typeof state.seq === 'number') p.lastSeq = state.seq;

      p.posHistory.push({ t: now, x: p.x, y: p.y, z: p.z });
      while (p.posHistory.length > 0 && now - p.posHistory[0].t > 1000) {
        p.posHistory.shift();
      }
    });

    socket.on('player:weapon_switch', (payload: { weaponId?: WeaponId }) => {
      const roomId = socketToRoom.get(socket.id);
      const room = roomId ? rooms.get(roomId) : undefined;
      const p = room?.players.get(socket.id);
      if (!room || !p || !p.alive || room.status !== 'playing') return;
      const reqW = payload?.weaponId;
      if (!reqW || !WEAPONS[reqW]) return;
      if (
        reqW !== p.ownedPrimary &&
        reqW !== p.secondaryWeaponId &&
        reqW !== 'tactical_knife' &&
        reqW !== 'karambit' &&
        reqW !== p.weaponId
      ) {
        return;
      }
      p.weaponId = reqW;
      p.reloading = false;
      socket.to(room.id).emit('player:weapon_switched', {
        playerId: socket.id,
        weaponId: reqW,
      });
    });

    socket.on('player:reload', (payload?: { weaponId?: WeaponId }) => {
      const roomId = socketToRoom.get(socket.id);
      const room = roomId ? rooms.get(roomId) : undefined;
      const p = room?.players.get(socket.id);
      if (!room || !p || !p.alive || room.status !== 'playing') return;
      p.reloading = true;
      const wDef = WEAPONS[payload?.weaponId && WEAPONS[payload.weaponId] ? payload.weaponId : p.weaponId];
      p.reloadTimer = wDef.reloadTime;
      socket.to(room.id).emit('player:reloaded', {
        playerId: socket.id,
        weaponId: p.weaponId,
      });
    });

    socket.on('chat:send', (payload: { text?: string; channel?: 'all' | 'team' }) => {
      const roomId = socketToRoom.get(socket.id);
      const room = roomId ? rooms.get(roomId) : undefined;
      const p = room?.players.get(socket.id);
      if (!room || !p) return;
      const rawText = String(payload?.text || '');
      if (!rawText.trim()) return;
      const channel = payload?.channel === 'team' ? 'team' : 'all';
      const entry = formatChatEntry({
        id: `chat-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
        senderId: socket.id,
        senderName: p.name,
        team: p.team,
        channel,
        text: rawText,
        timestamp: Date.now(),
      });
      if (!entry.text) return;
      if (channel === 'team') {
        for (const [sid, mate] of room.players.entries()) {
          if (!mate.isBot && mate.team === p.team) {
            io.to(sid).emit('chat:message', entry);
          }
        }
      } else {
        io.to(room.id).emit('chat:message', entry);
      }
    });

    socket.on(
      'player:buy',
      (payload: {
        itemType?: 'weapon' | 'armor' | 'kit' | 'grenade';
        id?: string;
        withHelmet?: boolean;
      }) => {
        const roomId = socketToRoom.get(socket.id);
        const room = roomId ? rooms.get(roomId) : undefined;
        const actor = room?.players.get(socket.id);
        if (!room || !actor || room.status !== 'playing' || !actor.alive) {
          socket.emit('buy:result', { ok: false, reason: 'Cannot purchase while inactive' });
          return;
        }

        const cfg = getModeConfig(room.mode);
        const map = MAPS[room.mapId] || MAPS.desert_strike;
        const spawns = actor.team === 'T' ? map.spawnsT : map.spawnsCT;
        const inBuyZone = Math.hypot(actor.x - spawns[0].x, actor.z - spawns[0].z) < 12.5;
        const roundElapsed = cfg.roundDuration - room.phaseTimeRemaining;
        const canBuyNow =
          !cfg.hasEconomy ||
          room.roundPhase === 'freeze' ||
          (room.roundPhase === 'live' && roundElapsed <= 25 && inBuyZone);

        if (!canBuyNow) {
          socket.emit('buy:result', {
            ok: false,
            reason: 'Buy period expired or outside spawn zone',
            money: actor.money,
          });
          return;
        }

        const itemType = payload?.itemType;
        if (itemType === 'weapon' && payload.id && WEAPONS[payload.id as WeaponId]) {
          const wDef = WEAPONS[payload.id as WeaponId];
          if (wDef.teamRestriction && wDef.teamRestriction !== actor.team) {
            socket.emit('buy:result', { ok: false, reason: 'Faction restricted', money: actor.money });
            return;
          }
          if (!canAffordPurchase(actor.money, wDef.price)) {
            socket.emit('buy:result', { ok: false, reason: 'Insufficient funds', money: actor.money });
            return;
          }
          actor.money -= wDef.price;
          if (wDef.slot === 1) actor.ownedPrimary = wDef.id;
          else if (wDef.slot === 2) actor.secondaryWeaponId = wDef.id;
          actor.weaponId = wDef.id;
          actor.reloading = false;
          actor.serverWeaponLockUntil = Date.now() + 650;
          socket.emit('buy:result', {
            ok: true,
            money: actor.money,
            weaponId: actor.weaponId,
          });
          return;
        }

        if (itemType === 'armor') {
          const withHelmet = Boolean(payload.withHelmet);
          if (actor.armor >= 100 && (!withHelmet || actor.hasHelmet)) {
            socket.emit('buy:result', { ok: false, reason: 'Already armored', money: actor.money });
            return;
          }
          const cost = withHelmet ? (actor.armor >= 100 ? 350 : 1000) : 650;
          if (!canAffordPurchase(actor.money, cost)) {
            socket.emit('buy:result', { ok: false, reason: 'Insufficient funds', money: actor.money });
            return;
          }
          actor.money -= cost;
          actor.armor = 100;
          if (withHelmet) actor.hasHelmet = true;
          socket.emit('buy:result', {
            ok: true,
            money: actor.money,
            armor: actor.armor,
            hasHelmet: actor.hasHelmet,
          });
          return;
        }

        if (itemType === 'kit') {
          if (actor.team !== 'CT' || actor.hasDefuseKit || !canAffordPurchase(actor.money, 400)) {
            socket.emit('buy:result', { ok: false, reason: 'Kit unavailable', money: actor.money });
            return;
          }
          actor.money -= 400;
          actor.hasDefuseKit = true;
          socket.emit('buy:result', {
            ok: true,
            money: actor.money,
            hasDefuseKit: true,
          });
          return;
        }

        if (itemType === 'grenade' && payload.id && GRENADES[payload.id as GrenadeId]) {
          const gDef = GRENADES[payload.id as GrenadeId];
          if (gDef.teamRestriction && gDef.teamRestriction !== actor.team) {
            socket.emit('buy:result', { ok: false, reason: 'Faction restricted', money: actor.money });
            return;
          }
          const list = actor.grenades || [];
          if (list.length >= 4 || !canAffordPurchase(actor.money, gDef.price)) {
            socket.emit('buy:result', { ok: false, reason: 'Cannot carry more grenades', money: actor.money });
            return;
          }
          actor.money -= gDef.price;
          list.push(gDef.id);
          actor.grenades = list;
          socket.emit('buy:result', {
            ok: true,
            money: actor.money,
            grenadeId: gDef.id,
          });
        }
      }
    );

    socket.on('player:shoot', (shot) => {
      const roomId = socketToRoom.get(socket.id);
      const room = roomId ? rooms.get(roomId) : undefined;
      if (!room || room.status !== 'playing') return;
      if (room.roundPhase === 'freeze' || room.roundPhase === 'round_end' || room.roundPhase === 'match_end') {
        return;
      }
      const shooter = room.players.get(socket.id);
      if (!shooter || !shooter.alive || shooter.reloading) return;

      if (shot?.shotId && isDuplicateActionId(room.seenActionIds, room.seenActionQueue, String(shot.shotId), 512)) {
        return;
      }

      const weaponId: WeaponId = WEAPONS[shot?.weaponId as WeaponId]
        ? (shot.weaponId as WeaponId)
        : shooter.weaponId;
      // Validate shooter actually holds/owns this weapon
      if (
        weaponId !== shooter.weaponId &&
        weaponId !== shooter.ownedPrimary &&
        weaponId !== shooter.secondaryWeaponId &&
        weaponId !== 'tactical_knife' &&
        weaponId !== 'karambit'
      ) {
        return;
      }
      const wDef = WEAPONS[weaponId];

      // Validate origin & hitPoint finiteness
      const ox = Number(shot?.origin?.[0]);
      const oy = Number(shot?.origin?.[1]);
      const oz = Number(shot?.origin?.[2]);
      const hx = Number(shot?.hitPoint?.[0]);
      const hy = Number(shot?.hitPoint?.[1]);
      const hz = Number(shot?.hitPoint?.[2]);
      if (
        !Number.isFinite(ox) || !Number.isFinite(oy) || !Number.isFinite(oz) ||
        !Number.isFinite(hx) || !Number.isFinite(hy) || !Number.isFinite(hz)
      ) {
        return;
      }

      // Server rate-limit guard per weapon fire rate
      const now = Date.now();
      const minIntervalMs = (60000 / Math.max(40, wDef.fireRateRPM)) * 0.72;
      if (wDef.category !== 'shotgun' && now - shooter.lastShotAt < minIntervalMs) {
        return;
      }
      shooter.lastShotAt = now;

      socket.to(roomId!).emit('player:shot', {
        shooterId: socket.id,
        weaponId,
        origin: [ox, oy, oz],
        hitPoint: [hx, hy, hz],
      });

      if (shot?.hitPlayerId) {
        const target = room.players.get(String(shot.hitPlayerId));
        if (
          target &&
          target.alive &&
          target.id !== shooter.id &&
          (target.team !== shooter.team || room.mode === 'deathmatch' || room.mode === 'arms_race' || room.settings.friendlyFire)
        ) {
          // Lag-compensated rewind lookup (target position at shooter's perception time)
          const rewindMs = Math.min(250, Math.max(0, shooter.ping * 0.5));
          const targetTime = now - rewindMs;
          let tx = target.x;
          let ty = target.y;
          let tz = target.z;
          for (let i = target.posHistory.length - 1; i >= 0; i--) {
            if (target.posHistory[i].t <= targetTime) {
              tx = target.posHistory[i].x;
              ty = target.posHistory[i].y;
              tz = target.posHistory[i].z;
              break;
            }
          }

          const distMeters = Math.hypot(shooter.x - tx, shooter.z - tz);
          const maxWeaponRange = wDef.category === 'knife' ? 3.2 : 165;
          if (distMeters > maxWeaponRange) {
            return;
          }

          // Server wall-occlusion verification (reject hits through solid walls)
          const map = MAPS[room.mapId] || MAPS.desert_strike;
          const shooterEyeY = shooter.y + (shooter.crouching ? 1.12 : 1.55);
          const targetCenterY = ty + (target.crouching ? 0.95 : 1.38);
          if (!hasLineOfSight(shooter.x, shooterEyeY, shooter.z, tx, targetCenterY, tz, map.blocks)) {
            return;
          }

          // Verify shot ray direction reasonably aligns with vector toward rewound target
          const rayDx = hx - ox;
          const rayDy = hy - oy;
          const rayDz = hz - oz;
          const rayLen = Math.hypot(rayDx, rayDy, rayDz) || 1;
          const toTx = tx - shooter.x;
          const toTy = targetCenterY - shooterEyeY;
          const toTz = tz - shooter.z;
          const toLen = Math.hypot(toTx, toTy, toTz) || 1;
          const alignDot = (rayDx * toTx + rayDy * toTy + rayDz * toTz) / (rayLen * toLen);
          if (toLen > 2.2 && alignDot < 0.72) {
            return;
          }

          const hitZone: HitZone =
            shot.hitZone === 'head' || shot.hitZone === 'stomach' || shot.hitZone === 'leg'
              ? shot.hitZone
              : 'chest';

          // Server computes authoritative damage (never trusting shot.damage!)
          const dmgRes = calculateWeaponDamage({
            weaponId,
            hitZone,
            distanceMeters: distMeters,
            targetArmor: target.armor,
            targetHasHelmet: target.hasHelmet,
          });

          target.hp = Math.max(0, target.hp - dmgRes.hpDamage);
          target.armor = Math.max(0, target.armor - dmgRes.armorDamage);
          const killed = target.hp <= 0;

          if (killed) {
            target.alive = false;
            target.deaths += 1;
            target.respawnTimer = getModeConfig(room.mode).respawnTime;
            shooter.kills += 1;
            shooter.score += dmgRes.isHeadshot ? 3 : 2;
            shooter.money = clampMoney(shooter.money + wDef.killReward, room.mode);
            if (room.mode === 'deathmatch' || room.mode === 'arms_race') {
              if (shooter.team === 'T') room.scoreT += 1;
              else room.scoreCT += 1;
            }
            if (target.hasBomb && !room.bombPlanted) {
              target.hasBomb = false;
              room.droppedBombPos = { x: target.x, y: target.y, z: target.z };
              io.to(roomId!).emit('bomb:event', {
                type: 'dropped',
                pos: [target.x, target.y, target.z],
              });
            }
          }

          io.to(roomId!).emit('player:damaged', {
            targetId: target.id,
            attackerId: shooter.id,
            damage: dmgRes.hpDamage,
            armorRemaining: target.armor,
            headshot: dmgRes.isHeadshot,
            weaponId,
            killed,
            hpRemaining: target.hp,
          });
        }
      }
    });

    socket.on('grenade:throw', (data) => {
      const roomId = socketToRoom.get(socket.id);
      if (!roomId) return;
      socket.to(roomId).emit('grenade:spawned', {
        id: `g-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
        ...data,
      });
    });

    socket.on('bomb:action', (data: { type: 'planted' | 'defused'; site: 'A' | 'B'; pos?: [number, number, number] }) => {
      const roomId = socketToRoom.get(socket.id);
      const room = roomId ? rooms.get(roomId) : undefined;
      const actor = room?.players.get(socket.id);
      if (!room || !actor || !actor.alive) return;

      if (data.type === 'planted' && actor.team === 'T' && !room.bombPlanted && room.roundPhase === 'live') {
        room.bombPlanted = true;
        room.bombSite = data.site === 'B' ? 'B' : 'A';
        room.bombPos = data.pos
          ? { x: data.pos[0], y: data.pos[1], z: data.pos[2] }
          : { x: actor.x, y: actor.y, z: actor.z };
        room.bombTimer = 40;
        room.roundPhase = 'bomb_planted';
        room.phaseTimeRemaining = 40;
        actor.hasBomb = false;
        actor.money = clampMoney(actor.money + 300, room.mode);
        io.to(roomId!).emit('bomb:event', {
          type: 'planted',
          site: room.bombSite,
          pos: [room.bombPos.x, room.bombPos.y, room.bombPos.z],
        });
      } else if (data.type === 'defused' && actor.team === 'CT' && room.bombPlanted && room.roundPhase === 'bomb_planted') {
        room.bombPlanted = false;
        actor.money = clampMoney(actor.money + 300, room.mode);
        io.to(roomId!).emit('bomb:event', { type: 'defused', site: room.bombSite || 'A' });
        endServerRound(room, 'CT', 'bomb_defused', io);
      }
    });

    socket.on('disconnect', () => {
      matchmakingQueue.delete(socket.id);
      leaveCurrentRoom(socket.id, false);
      socketIdentity.delete(socket.id);
    });
  });

  function leaveCurrentRoom(socketId: string, explicitLeave: boolean) {
    const roomId = socketToRoom.get(socketId);
    if (!roomId) return;
    const room = rooms.get(roomId);
    if (!room) {
      socketToRoom.delete(socketId);
      return;
    }

    const p = room.players.get(socketId);
    const sock = io.sockets.sockets.get(socketId);
    sock?.leave(roomId);

    // If match is playing and disconnect was unintentional, hold seat for 45s reconnect recovery
    if (!explicitLeave && room.status === 'playing' && p) {
      p.connected = false;
      p.disconnectedAt = Date.now();
      io.to(roomId).emit('room:state', serializeRoomState(room));
      return;
    }

    socketToRoom.delete(socketId);
    room.players.delete(socketId);
    sock?.emit('room:state', null);

    const hasHuman = Array.from(room.players.values()).some((x) => !x.isBot);
    if (!hasHuman) {
      room.players.clear();
      rooms.delete(roomId);
    } else {
      if (room.hostId === socketId) {
        const nextHost =
          Array.from(room.players.values()).find((x) => !x.isBot && x.connected) ||
          Array.from(room.players.values()).find((x) => !x.isBot);
        if (nextHost) room.hostId = nextHost.id;
      }
      io.to(roomId).emit('room:state', serializeRoomState(room));
    }
    io.emit('rooms:update', serializeRoomSummaries());
  }

  // ===================================================================
  // MATCHMAKING SCHEDULER (1 Hz)
  // ===================================================================
  setInterval(() => {
    const now = Date.now();
    // Emit live queue status to each waiting player
    for (const q of matchmakingQueue.values()) {
      const waitSec = Math.floor((now - q.joinedAtMs) / 1000);
      io.to(q.socketId).emit('matchmaking:status', {
        queued: true,
        mode: q.mode,
        region: q.region,
        waitSeconds: waitSec,
        currentTolerance: getMatchmakingMmrTolerance(waitSec),
        playersInQueue: matchmakingQueue.size,
      });
    }

    // Attempt real pair/squad matching across queued sockets
    const list = Array.from(matchmakingQueue.values());
    const matchedIds = new Set<string>();

    for (let i = 0; i < list.length; i++) {
      const a = list[i];
      if (matchedIds.has(a.socketId)) continue;
      const cfg = getModeConfig(a.mode);
      const maxRoomPlayers = cfg.teamSize * 2;
      const group: QueuedPlayer[] = [a];

      for (let j = i + 1; j < list.length && group.length < maxRoomPlayers; j++) {
        const b = list[j];
        if (matchedIds.has(b.socketId)) continue;
        if (canMatchPlayers(a, b, now)) {
          group.push(b);
        }
      }

      // Form a real match room as soon as >= 2 real players match
      if (group.length >= 2) {
        const roomId = `MM-${Math.random().toString(36).slice(2, 7).toUpperCase()}`;
        const inviteCode = generateInviteCode();
        const maps: MapId[] = ['desert_strike', 'urban_mirage', 'industrial_factory'];
        const chosenMap = maps[Math.floor(Math.random() * maps.length)];

        const room: ServerRoom = {
          id: roomId,
          inviteCode,
          name: `${a.mode.toUpperCase()} Match`,
          mode: a.mode,
          mapId: chosenMap,
          region: a.region,
          hostId: a.socketId,
          isPrivate: false,
          status: 'lobby',
          matchInstanceId: `srv-${roomId}-init`,
          seenActionIds: new Set(),
          seenActionQueue: [],
          tickRateHz: 20,
          serverResponseMs: 2,
          lastTickAt: Date.now(),
          settings: {
            maxRounds: cfg.maxRounds,
            friendlyFire: false,
            fillBots: false,
            botDifficulty: 'normal',
          },
          scoreT: 0,
          scoreCT: 0,
          roundNumber: 1,
          roundPhase: 'freeze',
          phaseTimeRemaining: cfg.freezeTime,
          tLossStreak: 0,
          ctLossStreak: 0,
          bombPlanted: false,
          bombSite: null,
          bombPos: null,
          droppedBombPos: null,
          bombTimer: 40,
          snapshotSeq: 0,
          players: new Map(),
        };

        group.forEach((qp, idx) => {
          matchedIds.add(qp.socketId);
          matchmakingQueue.delete(qp.socketId);
          const team: Team = idx % 2 === 0 ? 'CT' : 'T';
          const sp = createServerPlayerFromIdentity(qp.socketId, qp.playerId, team, qp.name);
          room.players.set(qp.socketId, sp);
          socketToRoom.set(qp.socketId, roomId);
          io.sockets.sockets.get(qp.socketId)?.join(roomId);
        });

        rooms.set(roomId, room);
        io.to(roomId).emit('matchmaking:found', { roomId, mode: room.mode, mapId: room.mapId });
        io.to(roomId).emit('room:state', serializeRoomState(room));
        io.emit('rooms:update', serializeRoomSummaries());
      }
    }
  }, 1000);

  // ===================================================================
  // AUTHORITATIVE WORLD SIMULATION & SNAPSHOT LOOP (20 Hz)
  // ===================================================================
  setInterval(() => {
    const dt = 0.05;
    const now = Date.now();

    for (const room of rooms.values()) {
      if (room.players.size === 0) continue;

      // Clean up expired disconnected seats (> 45s) and reap rooms with zero humans left
      for (const [sid, p] of room.players.entries()) {
        if (!p.isBot && !p.connected && p.disconnectedAt && now - p.disconnectedAt > 45000) {
          room.players.delete(sid);
          socketToRoom.delete(sid);
        }
      }
      if (!Array.from(room.players.values()).some((x) => !x.isBot)) {
        room.players.clear();
        rooms.delete(room.id);
        continue;
      }

      if (room.status !== 'playing') continue;

      const cfg = getModeConfig(room.mode);
      room.phaseTimeRemaining = Math.max(0, room.phaseTimeRemaining - dt);

      // Respawn in Deathmatch / Arms Race
      if (room.mode === 'deathmatch' || room.mode === 'arms_race') {
        const map = MAPS[room.mapId];
        for (const p of room.players.values()) {
          if (!p.alive) {
            p.respawnTimer -= dt;
            if (p.respawnTimer <= 0) {
              const spList = p.team === 'T' ? map.spawnsT : map.spawnsCT;
              const sp = spList[Math.floor(Math.random() * spList.length)];
              p.x = sp.x;
              p.y = sp.y;
              p.z = sp.z;
              p.hp = 100;
              p.armor = 100;
              p.alive = true;
              p.reloading = false;
              if (p.isBot) {
                const wDef = WEAPONS[p.weaponId];
                p.ammoInMag = wDef.magazineSize;
                p.ammoReserve = wDef.reserveAmmo;
              }
            }
          }
        }
        if (room.phaseTimeRemaining <= 0) {
          const winner: Team | 'DRAW' =
            room.scoreT > room.scoreCT ? 'T' : room.scoreCT > room.scoreT ? 'CT' : 'DRAW';
          finishServerMatch(room, winner, io);
          continue;
        }
      } else {
        // Round state machine for Bomb modes
        if (room.roundPhase === 'freeze') {
          if (room.phaseTimeRemaining <= 0) {
            room.roundPhase = 'live';
            room.phaseTimeRemaining = cfg.roundDuration;
          }
        } else if (room.roundPhase === 'round_end') {
          if (room.phaseTimeRemaining <= 0) {
            const winner = checkMatchWinner(
              room.mode,
              room.scoreT,
              room.scoreCT,
              room.roundNumber,
              room.settings.maxRounds
            );
            if (winner) {
              finishServerMatch(room, winner, io);
              continue;
            } else {
              room.roundNumber += 1;
              resetServerRound(room, io, false);
            }
          }
        } else if (room.roundPhase === 'live' || room.roundPhase === 'bomb_planted') {
          const playersArr = Array.from(room.players.values());
          const hasBothTeams =
            playersArr.some((p) => p.team === 'T') && playersArr.some((p) => p.team === 'CT');

          if (room.roundPhase === 'bomb_planted') {
            room.bombTimer = Math.max(0, room.bombTimer - dt);
            room.phaseTimeRemaining = room.bombTimer;
            if (room.bombTimer <= 0) {
              room.bombPlanted = false;
              endServerRound(room, 'T', 'bomb_exploded', io);
            }
          }

          if (hasBothTeams && (room.roundPhase as RoundPhase) !== 'round_end') {
            const aliveT = playersArr.filter((p) => p.team === 'T' && p.alive).length;
            const aliveCT = playersArr.filter((p) => p.team === 'CT' && p.alive).length;
            if (aliveCT === 0) {
              endServerRound(room, 'T', 'elimination', io);
            } else if (aliveT === 0 && !room.bombPlanted) {
              endServerRound(room, 'CT', 'elimination', io);
            } else if (room.roundPhase === 'live' && room.phaseTimeRemaining <= 0) {
              endServerRound(room, 'CT', 'time_expired', io);
            }
          }
        }
      }

      // Dropped bomb pickup by alive T players/bots
      const map = MAPS[room.mapId] || MAPS.desert_strike;
      if (room.droppedBombPos && !room.bombPlanted && room.roundPhase === 'live') {
        for (const p of room.players.values()) {
          if (p.team === 'T' && p.alive) {
            const d = Math.hypot(p.x - room.droppedBombPos.x, p.z - room.droppedBombPos.z);
            if (d < 1.6) {
              p.hasBomb = true;
              room.droppedBombPos = null;
              io.to(room.id).emit('bomb:event', { type: 'picked_up', carrierId: p.id });
              break;
            }
          }
        }
      }

      // Server-side Fill-Bot AI simulation
      if (
        room.roundPhase === 'live' ||
        room.roundPhase === 'bomb_planted' ||
        room.mode === 'deathmatch' ||
        room.mode === 'arms_race'
      ) {
        const playersList = Array.from(room.players.values());
        const entityViews: BotEntityView[] = playersList.map((pl) => ({
          id: pl.id,
          team: pl.team,
          alive: pl.alive,
          hp: pl.hp,
          money: pl.money,
          x: pl.x,
          y: pl.y,
          z: pl.z,
          yaw: pl.yaw,
          pitch: pl.pitch,
          crouching: pl.crouching,
          hasBomb: pl.hasBomb,
          activeWeaponId: pl.weaponId,
          primaryWeaponId: pl.ownedPrimary || null,
          secondaryWeaponId: pl.secondaryWeaponId || (pl.team === 'T' ? 'glock18' : 'usps'),
          ammoInMag: pl.ammoInMag ?? WEAPONS[pl.weaponId].magazineSize,
          ammoReserve: pl.ammoReserve ?? WEAPONS[pl.weaponId].reserveAmmo,
          reloading: Boolean(pl.reloading),
        }));

        for (const bot of playersList) {
          if (!bot.isBot || !bot.alive || !bot.botAgent) continue;

          if (bot.fireTimer && bot.fireTimer > 0) bot.fireTimer = Math.max(0, bot.fireTimer - dt);
          if (bot.reloading && bot.reloadTimer !== undefined) {
            bot.reloadTimer -= dt;
            if (bot.reloadTimer <= 0) {
              bot.reloading = false;
              const wDef = WEAPONS[bot.weaponId];
              const curMag = bot.ammoInMag ?? 0;
              const curRes = bot.ammoReserve ?? 0;
              const need = wDef.magazineSize - curMag;
              const load = Math.min(need, curRes);
              bot.ammoInMag = curMag + load;
              bot.ammoReserve = curRes - load;
            }
          }

          const decision = stepBotAI(
            entityViews.find((v) => v.id === bot.id)!,
            bot.botAgent,
            entityViews,
            map,
            room.bombPlanted,
            room.bombPos,
            room.droppedBombPos,
            dt,
            room.settings.botDifficulty || 'normal',
            []
          );

          if (decision.wantsSwitchSlot === 2 && bot.secondaryWeaponId && bot.weaponId !== bot.secondaryWeaponId) {
            bot.weaponId = bot.secondaryWeaponId;
            bot.reloading = false;
            bot.ammoInMag = WEAPONS[bot.weaponId].magazineSize;
          } else if (decision.wantsSwitchSlot === 3) {
            bot.weaponId = 'tactical_knife';
            bot.reloading = false;
          }

          if (decision.wantsReload && !bot.reloading && (bot.ammoReserve ?? 0) > 0) {
            bot.reloading = true;
            bot.reloadTimer = WEAPONS[bot.weaponId].reloadTime;
          }

          bot.yaw = decision.targetYaw;
          bot.pitch = decision.targetPitch;
          bot.crouching = decision.wantsCrouch;

          const spd =
            (decision.wantsPlant || decision.wantsDefuse ? 0 : 4.2) *
            WEAPONS[bot.weaponId].moveSpeedMult *
            (bot.crouching ? 0.58 : 1);
          const nextX = bot.x + decision.moveX * spd * dt;
          const nextZ = bot.z + decision.moveZ * spd * dt;
          let vy = bot.vy ?? 0;
          if (decision.wantsJump && bot.grounded !== false) vy = 5.9;
          vy -= 18 * dt;
          const col = resolvePlayerCollisions(
            { x: nextX, y: bot.y + vy * dt, z: nextZ, vy, grounded: bot.grounded !== false },
            0.38,
            bot.crouching ? 1.3 : 1.8,
            map.blocks,
            map.bounds
          );
          bot.x = col.x;
          bot.y = col.y;
          bot.z = col.z;
          bot.vy = col.vy;
          bot.grounded = col.grounded;

          bot.posHistory.push({ t: now, x: bot.x, y: bot.y, z: bot.z });
          while (bot.posHistory.length > 0 && now - bot.posHistory[0].t > 1000) {
            bot.posHistory.shift();
          }

          // Bot bomb plant/defuse
          if (decision.wantsPlant && bot.team === 'T' && bot.hasBomb && !room.bombPlanted && room.roundPhase === 'live') {
            room.botPlantingId = bot.id;
            room.botPlantTimer = (room.botPlantTimer || 0) + dt;
            if (room.botPlantTimer >= 3.2) {
              const dA = Math.hypot(bot.x - map.siteA.x, bot.z - map.siteA.z);
              const dB = Math.hypot(bot.x - map.siteB.x, bot.z - map.siteB.z);
              room.bombPlanted = true;
              room.bombSite = dA <= dB ? 'A' : 'B';
              room.bombPos = { x: bot.x, y: bot.y, z: bot.z };
              room.bombTimer = 40;
              room.roundPhase = 'bomb_planted';
              room.phaseTimeRemaining = 40;
              bot.hasBomb = false;
              bot.money = clampMoney(bot.money + 300, room.mode);
              room.botPlantTimer = 0;
              room.botPlantingId = null;
              io.to(room.id).emit('bomb:event', {
                type: 'planted',
                site: room.bombSite,
                pos: [room.bombPos.x, room.bombPos.y, room.bombPos.z],
              });
            }
          } else if (room.botPlantingId === bot.id) {
            room.botPlantingId = null;
            room.botPlantTimer = 0;
          }

          if (decision.wantsDefuse && bot.team === 'CT' && room.bombPlanted && room.roundPhase === 'bomb_planted') {
            room.botDefusingId = bot.id;
            room.botDefuseTimer = (room.botDefuseTimer || 0) + dt;
            const need = bot.hasDefuseKit ? 5.0 : 10.0;
            if (room.botDefuseTimer >= need) {
              room.bombPlanted = false;
              bot.money = clampMoney(bot.money + 300, room.mode);
              room.botDefuseTimer = 0;
              room.botDefusingId = null;
              io.to(room.id).emit('bomb:event', { type: 'defused', site: room.bombSite || 'A' });
              endServerRound(room, 'CT', 'bomb_defused', io);
            }
          } else if (room.botDefusingId === bot.id) {
            room.botDefusingId = null;
            room.botDefuseTimer = 0;
          }

          // Bot firing
          if (decision.wantsFire && !bot.reloading && (bot.fireTimer || 0) <= 0) {
            const wDef = WEAPONS[bot.weaponId];
            if (wDef.category !== 'knife' && (bot.ammoInMag ?? 0) <= 0) continue;
            if (wDef.category !== 'knife') bot.ammoInMag = (bot.ammoInMag ?? 1) - 1;
            bot.fireTimer = 60 / wDef.fireRateRPM;
            const eyeY = bot.y + (bot.crouching ? 1.12 : 1.55);
            const aimYaw = bot.yaw + (Math.random() - 0.5) * decision.aimJitterRad * 2;
            const aimPitch = bot.pitch + (Math.random() - 0.5) * decision.aimJitterRad * 1.4;
            const dirX = -Math.sin(aimYaw) * Math.cos(aimPitch);
            const dirY = Math.sin(aimPitch);
            const dirZ = -Math.cos(aimYaw) * Math.cos(aimPitch);
            let hitX = bot.x + dirX * 45;
            let hitY = eyeY + dirY * 45;
            let hitZ = bot.z + dirZ * 45;

            const maxRange = wDef.category === 'knife' ? 2.4 : 85;
            let bestDist = maxRange;
            let hitTarget: ServerPlayer | null = null;
            let hitZone: HitZone = 'chest';

            for (const target of playersList) {
              if (!target.alive || target.id === bot.id || target.team === bot.team) continue;
              const tCenterY = target.y + (target.crouching ? 0.65 : 0.92);
              const vx = target.x - bot.x;
              const vyTarget = tCenterY - eyeY;
              const vz = target.z - bot.z;
              const proj = vx * dirX + vyTarget * dirY + vz * dirZ;
              if (proj <= 0.3 || proj >= bestDist) continue;
              const px = bot.x + dirX * proj;
              const py = eyeY + dirY * proj;
              const pz = bot.z + dirZ * proj;
              const perpDist = Math.hypot(target.x - px, target.z - pz);
              const yDiff = py - target.y;
              const height = target.crouching ? 1.25 : 1.75;
              if (perpDist <= 0.44 && yDiff >= 0 && yDiff <= height) {
                if (hasLineOfSight(bot.x, eyeY, bot.z, target.x, target.y + 1.25, target.z, map.blocks)) {
                  bestDist = proj;
                  hitTarget = target;
                  hitX = px;
                  hitY = py;
                  hitZ = pz;
                  hitZone = yDiff > height * 0.78 ? 'head' : yDiff < height * 0.35 ? 'leg' : 'chest';
                }
              }
            }

            io.to(room.id).emit('player:shot', {
              shooterId: bot.id,
              weaponId: bot.weaponId,
              origin: [bot.x, eyeY - 0.08, bot.z],
              hitPoint: [hitX, hitY, hitZ],
            });

            if (hitTarget) {
              const dmgRes = calculateWeaponDamage({
                weaponId: bot.weaponId,
                hitZone,
                distanceMeters: bestDist,
                targetArmor: hitTarget.armor,
                targetHasHelmet: hitTarget.hasHelmet,
              });
              hitTarget.hp = Math.max(0, hitTarget.hp - dmgRes.hpDamage);
              hitTarget.armor = Math.max(0, hitTarget.armor - dmgRes.armorDamage);
              const killed = hitTarget.hp <= 0;
              if (killed) {
                hitTarget.alive = false;
                hitTarget.deaths += 1;
                hitTarget.respawnTimer = cfg.respawnTime;
                bot.kills += 1;
                bot.score += dmgRes.isHeadshot ? 3 : 2;
                bot.money = clampMoney(bot.money + wDef.killReward, room.mode);
                if (room.mode === 'deathmatch' || room.mode === 'arms_race') {
                  if (bot.team === 'T') room.scoreT += 1;
                  else room.scoreCT += 1;
                }
                if (hitTarget.hasBomb && !room.bombPlanted) {
                  hitTarget.hasBomb = false;
                  room.droppedBombPos = { x: hitTarget.x, y: hitTarget.y, z: hitTarget.z };
                  io.to(room.id).emit('bomb:event', {
                    type: 'dropped',
                    pos: [hitTarget.x, hitTarget.y, hitTarget.z],
                  });
                }
              }
              io.to(room.id).emit('player:damaged', {
                targetId: hitTarget.id,
                attackerId: bot.id,
                damage: dmgRes.hpDamage,
                armorRemaining: hitTarget.armor,
                headshot: dmgRes.isHeadshot,
                weaponId: bot.weaponId,
                killed,
                hpRemaining: hitTarget.hp,
              });
            }
          }
        }
      }

      const tickStart = Date.now();
      const elapsedTick = Math.max(10, tickStart - (room.lastTickAt || tickStart - 50));
      room.lastTickAt = tickStart;
      room.tickRateHz = Math.round(room.tickRateHz * 0.7 + (1000 / elapsedTick) * 0.3);

      // Clear human reload flags server-side when timer expires
      for (const pl of room.players.values()) {
        if (!pl.isBot && pl.reloading && pl.reloadTimer !== undefined) {
          pl.reloadTimer -= dt;
          if (pl.reloadTimer <= 0) {
            pl.reloading = false;
            pl.reloadTimer = 0;
          }
        }
      }

      const round3 = (n: number) => Math.round(n * 1000) / 1000;
      room.snapshotSeq += 1;
      room.serverResponseMs = Math.max(1, Date.now() - now);
      const snapshot = {
        seq: room.snapshotSeq,
        serverTs: now,
        tickRateHz: room.tickRateHz,
        serverResponseMs: room.serverResponseMs,
        roundState: {
          phase: room.roundPhase,
          roundNumber: room.roundNumber,
          phaseTimeRemaining: Math.round(room.phaseTimeRemaining * 10) / 10,
          scoreT: room.scoreT,
          scoreCT: room.scoreCT,
          bombPlanted: room.bombPlanted,
          bombTimer: Math.round(room.bombTimer * 10) / 10,
          bombSite: room.bombSite,
          bombPos: room.bombPos,
          droppedBombPos: room.droppedBombPos,
        },
        players: Array.from(room.players.values()).map((p) => ({
          id: p.id,
          name: p.name,
          team: p.team,
          isBot: Boolean(p.isBot),
          x: round3(p.x),
          y: round3(p.y),
          z: round3(p.z),
          yaw: round3(p.yaw),
          pitch: round3(p.pitch),
          hp: p.hp,
          armor: p.armor,
          hasHelmet: p.hasHelmet,
          hasDefuseKit: p.hasDefuseKit,
          hasBomb: p.hasBomb,
          reloading: Boolean(p.reloading),
          alive: p.alive,
          weaponId: p.weaponId,
          crouching: p.crouching,
          kills: p.kills,
          deaths: p.deaths,
          money: p.money,
          ping: p.ping,
          lastSeq: p.lastSeq,
          agentId: p.agentId,
        })),
      };
      io.to(room.id).emit('world:snapshot', snapshot);
    }
  }, 50);

  if (process.env.NODE_ENV !== 'production') {
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.resolve(process.cwd(), 'dist');
    app.use(express.static(distPath));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  httpServer.listen(PORT, '0.0.0.0', () => {
    console.log(`Strike Protocol 2.0 server running on http://localhost:${PORT}`);
  });
}

startServer();
