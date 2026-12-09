import csv
import os
import random
import sys
import time
from collections import deque

import numpy as np
import torch
import torch.nn as nn
import torch.optim as optim

if "SUMO_HOME" not in os.environ:
    sys.exit("SUMO_HOME ortam değişkeni bulunamadı!")

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import traci

SEED = 42
random.seed(SEED)
np.random.seed(SEED)
torch.manual_seed(SEED)

SCENARIOS = [
    ("S1_Normal", "sumo_env/run_s1.sumocfg"),
    ("S2_Yuksek_Talep", "sumo_env/run_s2.sumocfg"),
    ("S3_Serit_Kapanmasi", "sumo_env/run_s3.sumocfg"),
]

MIN_CONTROL_GAP = 10
YELLOW_DURATION = 3
DECISION_INTERVAL = 5


class SumoMarlEnv:
    def __init__(self, cfg_file, max_steps=1800):
        self.cfg_file = cfg_file
        self.max_steps = max_steps
        self.tls_ids = []
        self.tls_info = {}
        self.last_switch = {}
        self.pending_target = {}
        self.yellow_timer = {}
        self.step_count = 0
        self.total_switches = 0
        self.queue_history = []
        self.wait_history = []
        self.speed_history = []

    def _analyze_phases(self):
        self.tls_info = {}
        for tls in self.tls_ids:
            logic = traci.trafficlight.getAllProgramLogics(tls)[0]
            green_phases = []
            for idx, phase in enumerate(logic.phases):
                st = phase.state
                if ("G" in st or "g" in st) and ("y" not in st and "Y" not in st):
                    green_phases.append(idx)
            self.tls_info[tls] = {
                "num_phases": len(logic.phases),
                "green_phases": green_phases if green_phases else [0],
            }

    def reset(self):
        try:
            traci.close()
        except Exception:
            pass
        traci.start(["sumo", "-c", self.cfg_file, "--seed", str(SEED), "--no-warnings", "true"])
        self.tls_ids = list(traci.trafficlight.getIDList())
        self._analyze_phases()
        self.last_switch = {t: -MIN_CONTROL_GAP for t in self.tls_ids}
        self.pending_target = {t: None for t in self.tls_ids}
        self.yellow_timer = {t: 0 for t in self.tls_ids}
        self.step_count = 0
        self.total_switches = 0
        self.queue_history = []
        self.wait_history = []
        self.speed_history = []
        return self._get_obs()

    def _get_obs(self):
        raw_metrics = {}
        for tls in self.tls_ids:
            lanes = list(set(traci.trafficlight.getControlledLanes(tls)))
            q_len = sum(traci.lane.getLastStepHaltingNumber(l) for l in lanes)
            w_time = sum(traci.lane.getWaitingTime(l) for l in lanes)
            spd = sum(traci.lane.getLastStepMeanSpeed(l) for l in lanes) / max(len(lanes), 1)
            occ = sum(traci.lane.getLastStepOccupancy(l) for l in lanes) / max(len(lanes), 1)
            raw_metrics[tls] = (q_len, w_time, spd, occ)

        obs_list = []
        for tls in self.tls_ids:
            q_len, w_time, spd, occ = raw_metrics[tls]
            other_q = [raw_metrics[o][0] for o in self.tls_ids if o != tls]
            neighbor_q = np.mean(other_q) if other_q else 0.0

            g_phases = self.tls_info[tls]["green_phases"]
            curr_p = traci.trafficlight.getPhase(tls)
            g_idx = g_phases.index(curr_p) if curr_p in g_phases else 0
            elapsed = min(self.step_count - self.last_switch[tls], 60) / 60.0

            obs_list.append(
                np.array(
                    [
                        min(q_len / 20.0, 2.0),
                        min(w_time / 200.0, 2.0),
                        min(spd / 15.0, 1.5),
                        min(occ / 100.0, 1.0),
                        g_idx / max(len(g_phases), 1),
                        elapsed,
                        min(neighbor_q / 20.0, 2.0),
                    ],
                    dtype=np.float32,
                )
            )
        return obs_list

    def step(self, actions):
        # actions: 0 = mevcut fazı koru, 1 = sonraki yeşil faza geç
        switched_flags = {t: 0.0 for t in self.tls_ids}
        for idx, tls in enumerate(self.tls_ids):
            g_phases = self.tls_info[tls]["green_phases"]
            if actions[idx] == 1 and len(g_phases) > 1 and self.pending_target[tls] is None:
                if (self.step_count - self.last_switch[tls]) >= MIN_CONTROL_GAP:
                    curr_p = traci.trafficlight.getPhase(tls)
                    if curr_p in g_phases:
                        next_g = g_phases[(g_phases.index(curr_p) + 1) % len(g_phases)]
                        yellow_idx = (curr_p + 1) % self.tls_info[tls]["num_phases"]
                        switched_flags[tls] = 1.0
                        self.total_switches += 1
                        if yellow_idx not in g_phases:
                            traci.trafficlight.setPhase(tls, yellow_idx)
                            self.pending_target[tls] = next_g
                            self.yellow_timer[tls] = YELLOW_DURATION
                        else:
                            traci.trafficlight.setPhase(tls, next_g)
                            self.last_switch[tls] = self.step_count

        step_q, step_w, step_s = [], [], []
        for _ in range(DECISION_INTERVAL):
            if self.step_count >= self.max_steps or traci.simulation.getMinExpectedNumber() <= 0:
                break
            for tls in self.tls_ids:
                if self.pending_target[tls] is not None:
                    self.yellow_timer[tls] -= 1
                    if self.yellow_timer[tls] <= 0:
                        traci.trafficlight.setPhase(tls, self.pending_target[tls])
                        self.pending_target[tls] = None
                        self.last_switch[tls] = self.step_count
            traci.simulationStep()
            self.step_count += 1

            for tls in self.tls_ids:
                lanes = list(set(traci.trafficlight.getControlledLanes(tls)))
                step_q.append(sum(traci.lane.getLastStepHaltingNumber(l) for l in lanes))
                step_w.append(sum(traci.lane.getWaitingTime(l) for l in lanes))
                step_s.append(sum(traci.lane.getLastStepMeanSpeed(l) for l in lanes) / max(len(lanes), 1))

        if step_q:
            self.queue_history.append(np.mean(step_q))
            self.wait_history.append(np.mean(step_w))
            self.speed_history.append(np.mean(step_s))

        next_obs = self._get_obs()
        rewards = []
        for idx, tls in enumerate(self.tls_ids):
            q_norm = next_obs[idx][0] * 20.0
            w_norm = next_obs[idx][1] * 200.0
            r_i = -(q_norm + 0.05 * w_norm + 0.5 * switched_flags[tls])
            rewards.append(float(r_i))

        done = self.step_count >= self.max_steps or traci.simulation.getMinExpectedNumber() <= 0
        return next_obs, rewards, done

    def close(self):
        try:
            traci.close()
        except Exception:
            pass


# --- 1. MADQN (Bağımsız Çoklu Ajan DQN) ---
class QNet(nn.Module):
    def __init__(self, obs_dim, act_dim):
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(obs_dim, 64),
            nn.ReLU(),
            nn.Linear(64, 64),
            nn.ReLU(),
            nn.Linear(64, act_dim),
        )

    def forward(self, x):
        return self.net(x)


class MADQNAgent:
    def __init__(self, n_agents=4, obs_dim=7, act_dim=2, lr=1e-3):
        self.n_agents = n_agents
        self.act_dim = act_dim
        self.q_nets = [QNet(obs_dim, act_dim) for _ in range(n_agents)]
        self.target_nets = [QNet(obs_dim, act_dim) for _ in range(n_agents)]
        for i in range(n_agents):
            self.target_nets[i].load_state_dict(self.q_nets[i].state_dict())
        self.optimizers = [optim.Adam(self.q_nets[i].parameters(), lr=lr) for i in range(n_agents)]
        self.buffer = deque(maxlen=5000)
        self.gamma = 0.95

    def select_actions(self, obs_list, eps=0.0):
        actions = []
        for i in range(self.n_agents):
            if random.random() < eps:
                actions.append(random.randrange(self.act_dim))
            else:
                with torch.no_grad():
                    q_vals = self.q_nets[i](torch.tensor(obs_list[i]).unsqueeze(0))
                    actions.append(int(torch.argmax(q_vals, dim=1).item()))
        return actions

    def store(self, obs, actions, rewards, next_obs, done):
        self.buffer.append((obs, actions, rewards, next_obs, done))

    def train_step(self, batch_size=64):
        if len(self.buffer) < batch_size:
            return
        batch = random.sample(self.buffer, batch_size)
        for i in range(self.n_agents):
            s = torch.tensor(np.array([b[0][i] for b in batch]), dtype=torch.float32)
            a = torch.tensor([b[1][i] for b in batch], dtype=torch.int64).unsqueeze(1)
            r = torch.tensor([b[2][i] for b in batch], dtype=torch.float32)
            ns = torch.tensor(np.array([b[3][i] for b in batch]), dtype=torch.float32)
            d = torch.tensor([float(b[4]) for b in batch], dtype=torch.float32)

            q_val = self.q_nets[i](s).gather(1, a).squeeze(1)
            with torch.no_grad():
                max_next_q = self.target_nets[i](ns).max(1)[0]
                target = r + self.gamma * max_next_q * (1.0 - d)
            loss = nn.MSELoss()(q_val, target)
            self.optimizers[i].zero_grad()
            loss.backward()
            self.optimizers[i].step()

    def update_targets(self):
        for i in range(self.n_agents):
            self.target_nets[i].load_state_dict(self.q_nets[i].state_dict())


# --- 2. QMIX (CTDE Monotonik Karıştırıcı Ağ) ---
class QMixer(nn.Module):
    def __init__(self, n_agents=4, state_dim=28, embed_dim=32):
        super().__init__()
        self.n_agents = n_agents
        self.embed_dim = embed_dim
        self.hyper_w1 = nn.Linear(state_dim, n_agents * embed_dim)
        self.hyper_b1 = nn.Linear(state_dim, embed_dim)
        self.hyper_w2 = nn.Linear(state_dim, embed_dim)
        self.hyper_b2 = nn.Sequential(nn.Linear(state_dim, embed_dim), nn.ReLU(), nn.Linear(embed_dim, 1))

    def forward(self, agent_qs, states):
        bs = agent_qs.size(0)
        agent_qs = agent_qs.view(bs, 1, self.n_agents)
        w1 = torch.abs(self.hyper_w1(states)).view(bs, self.n_agents, self.embed_dim)
        b1 = self.hyper_b1(states).view(bs, 1, self.embed_dim)
        hidden = torch.nn.functional.elu(torch.bmm(agent_qs, w1) + b1)
        w2 = torch.abs(self.hyper_w2(states)).view(bs, self.embed_dim, 1)
        b2 = self.hyper_b2(states).view(bs, 1, 1)
        q_tot = torch.bmm(hidden, w2) + b2
        return q_tot.view(bs)


class QMIXAgent:
    def __init__(self, n_agents=4, obs_dim=7, act_dim=2, lr=1e-3):
        self.n_agents = n_agents
        self.act_dim = act_dim
        self.agent_nets = nn.ModuleList([QNet(obs_dim, act_dim) for _ in range(n_agents)])
        self.target_agent_nets = nn.ModuleList([QNet(obs_dim, act_dim) for _ in range(n_agents)])
        self.mixer = QMixer(n_agents, n_agents * obs_dim)
        self.target_mixer = QMixer(n_agents, n_agents * obs_dim)
        self.update_targets()

        params = list(self.agent_nets.parameters()) + list(self.mixer.parameters())
        self.optimizer = optim.Adam(params, lr=lr)
        self.buffer = deque(maxlen=5000)
        self.gamma = 0.95

    def select_actions(self, obs_list, eps=0.0):
        actions = []
        for i in range(self.n_agents):
            if random.random() < eps:
                actions.append(random.randrange(self.act_dim))
            else:
                with torch.no_grad():
                    q_vals = self.agent_nets[i](torch.tensor(obs_list[i]).unsqueeze(0))
                    actions.append(int(torch.argmax(q_vals, dim=1).item()))
        return actions

    def store(self, obs, actions, rewards, next_obs, done):
        self.buffer.append((obs, actions, sum(rewards), next_obs, done))

    def train_step(self, batch_size=64):
        if len(self.buffer) < batch_size:
            return
        batch = random.sample(self.buffer, batch_size)
        states = torch.tensor(np.array([np.concatenate(b[0]) for b in batch]), dtype=torch.float32)
        next_states = torch.tensor(np.array([np.concatenate(b[3]) for b in batch]), dtype=torch.float32)
        r_tot = torch.tensor([b[2] for b in batch], dtype=torch.float32)
        dones = torch.tensor([float(b[4]) for b in batch], dtype=torch.float32)

        chosen_qs, target_max_qs = [], []
        for i in range(self.n_agents):
            o_i = torch.tensor(np.array([b[0][i] for b in batch]), dtype=torch.float32)
            a_i = torch.tensor([b[1][i] for b in batch], dtype=torch.int64).unsqueeze(1)
            no_i = torch.tensor(np.array([b[3][i] for b in batch]), dtype=torch.float32)
            chosen_qs.append(self.agent_nets[i](o_i).gather(1, a_i).squeeze(1))
            with torch.no_grad():
                target_max_qs.append(self.target_agent_nets[i](no_i).max(1)[0])

        q_tot = self.mixer(torch.stack(chosen_qs, dim=1), states)
        with torch.no_grad():
            target_q_tot = self.target_mixer(torch.stack(target_max_qs, dim=1), next_states)
            y = r_tot + self.gamma * target_q_tot * (1.0 - dones)

        loss = nn.MSELoss()(q_tot, y)
        self.optimizer.zero_grad()
        loss.backward()
        self.optimizer.step()

    def update_targets(self):
        self.target_agent_nets.load_state_dict(self.agent_nets.state_dict())
        self.target_mixer.load_state_dict(self.mixer.state_dict())


# --- 3. MAPPO (CTDE Ortak Aktör + Merkezi Eleştirmen) ---
class MAPPOAgent:
    def __init__(self, n_agents=4, obs_dim=7, act_dim=2, lr=1e-3):
        self.n_agents = n_agents
        self.actor = nn.Sequential(
            nn.Linear(obs_dim, 64),
            nn.Tanh(),
            nn.Linear(64, 64),
            nn.Tanh(),
            nn.Linear(64, act_dim),
        )
        self.critic = nn.Sequential(
            nn.Linear(n_agents * obs_dim, 64),
            nn.Tanh(),
            nn.Linear(64, 64),
            nn.Tanh(),
            nn.Linear(64, 1),
        )
        self.optimizer = optim.Adam(list(self.actor.parameters()) + list(self.critic.parameters()), lr=lr)
        self.gamma = 0.95
        self.clip_eps = 0.2
        self.rollout = []

    def select_actions(self, obs_list, deterministic=False):
        actions, log_probs = [], []
        for i in range(self.n_agents):
            logits = self.actor(torch.tensor(obs_list[i]).unsqueeze(0))
            dist = torch.distributions.Categorical(logits=logits)
            act = torch.argmax(logits, dim=1) if deterministic else dist.sample()
            actions.append(int(act.item()))
            log_probs.append(float(dist.log_prob(act).item()))
        return actions, log_probs

    def store(self, obs, actions, log_probs, rewards, done):
        self.rollout.append((obs, actions, log_probs, sum(rewards), done))

    def update(self):
        if not self.rollout:
            return
        states = torch.tensor(np.array([np.concatenate(x[0]) for x in self.rollout]), dtype=torch.float32)
        returns = []
        G = 0.0
        for _, _, _, r, done in reversed(self.rollout):
            if done:
                G = 0.0
            G = r + self.gamma * G
            returns.insert(0, G)
        returns_t = torch.tensor(returns, dtype=torch.float32)
        returns_t = (returns_t - returns_t.mean()) / (returns_t.std() + 1e-8)

        for _ in range(4):
            values = self.critic(states).squeeze(1)
            advantages = (returns_t - values.detach())
            actor_loss = 0.0
            for i in range(self.n_agents):
                obs_i = torch.tensor(np.array([x[0][i] for x in self.rollout]), dtype=torch.float32)
                act_i = torch.tensor([x[1][i] for x in self.rollout], dtype=torch.int64)
                old_lp_i = torch.tensor([x[2][i] for x in self.rollout], dtype=torch.float32)

                logits = self.actor(obs_i)
                dist = torch.distributions.Categorical(logits=logits)
                new_lp = dist.log_prob(act_i)
                ratio = torch.exp(new_lp - old_lp_i)
                surr1 = ratio * advantages
                surr2 = torch.clamp(ratio, 1.0 - self.clip_eps, 1.0 + self.clip_eps) * advantages
                actor_loss += -torch.min(surr1, surr2).mean() - 0.01 * dist.entropy().mean()

            critic_loss = nn.MSELoss()(values, returns_t)
            loss = (actor_loss / self.n_agents) + 0.5 * critic_loss
            self.optimizer.zero_grad()
            loss.backward()
            self.optimizer.step()

        self.rollout.clear()


def evaluate_policy(algo_name, agent):
    results = []
    for sc_name, cfg in SCENARIOS:
        env = SumoMarlEnv(cfg)
        obs = env.reset()
        done = False
        while not done:
            if algo_name == "MAPPO":
                actions, _ = agent.select_actions(obs, deterministic=True)
            else:
                actions = agent.select_actions(obs, eps=0.0)
            obs, _, done = env.step(actions)
        results.append({
            "Senaryo": sc_name,
            "Algoritma": algo_name,
            "Ort_Kuyruk": round(float(np.mean(env.queue_history)), 2),
            "Ort_Bekleme_sn": round(float(np.mean(env.wait_history)), 2),
            "Ort_Hiz_ms": round(float(np.mean(env.speed_history)), 2),
            "Faz_Degisimi": env.total_switches,
        })
        env.close()
        print(f"  [Test] {algo_name} | {sc_name} -> Kuyruk: {results[-1]['Ort_Kuyruk']}, Bekleme: {results[-1]['Ort_Bekleme_sn']} sn")
    return results


def main():
    all_rows = []
    if os.path.exists("sonuclar_faz1.csv"):
        with open("sonuclar_faz1.csv", "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                all_rows.append(row)

    # 1. MADQN Eğitimi
    print("\n=== 1/3: MADQN Eğitiliyor ===")
    madqn = MADQNAgent()
    for ep in range(9):
        sc_name, cfg = SCENARIOS[ep % len(SCENARIOS)]
        env = SumoMarlEnv(cfg)
        obs = env.reset()
        eps = max(0.05, 0.5 - ep * 0.05)
        done = False
        while not done:
            actions = madqn.select_actions(obs, eps=eps)
            next_obs, rewards, done = env.step(actions)
            madqn.store(obs, actions, rewards, next_obs, done)
            madqn.train_step()
            obs = next_obs
        madqn.update_targets()
        env.close()
        print(f"  MADQN Episode {ep+1}/9 ({sc_name}) tamamlandı.")
    all_rows.extend(evaluate_policy("MADQN", madqn))

    # 2. QMIX Eğitimi
    print("\n=== 2/3: QMIX (CTDE) Eğitiliyor ===")
    qmix = QMIXAgent()
    for ep in range(9):
        sc_name, cfg = SCENARIOS[ep % len(SCENARIOS)]
        env = SumoMarlEnv(cfg)
        obs = env.reset()
        eps = max(0.05, 0.5 - ep * 0.05)
        done = False
        while not done:
            actions = qmix.select_actions(obs, eps=eps)
            next_obs, rewards, done = env.step(actions)
            qmix.store(obs, actions, rewards, next_obs, done)
            qmix.train_step()
            obs = next_obs
        qmix.update_targets()
        env.close()
        print(f"  QMIX Episode {ep+1}/9 ({sc_name}) tamamlandı.")
    all_rows.extend(evaluate_policy("QMIX", qmix))

    # 3. MAPPO Eğitimi
    print("\n=== 3/3: MAPPO (CTDE) Eğitiliyor ===")
    mappo = MAPPOAgent()
    for ep in range(9):
        sc_name, cfg = SCENARIOS[ep % len(SCENARIOS)]
        env = SumoMarlEnv(cfg)
        obs = env.reset()
        done = False
        while not done:
            actions, log_probs = mappo.select_actions(obs, deterministic=False)
            next_obs, rewards, done = env.step(actions)
            mappo.store(obs, actions, log_probs, rewards, done)
            obs = next_obs
        mappo.update()
        env.close()
        print(f"  MAPPO Episode {ep+1}/9 ({sc_name}) tamamlandı.")
    all_rows.extend(evaluate_policy("MAPPO", mappo))

    # Final CSV Kaydet
    fieldnames = list(dict.fromkeys(k for r in all_rows for k in r.keys()))
    with open("sonuclar_final.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, restval="-")
        writer.writeheader()
        writer.writerows(all_rows)

    print("\nTüm 15 deney tamamlandı! Sonuçlar 'sonuclar_final.csv' dosyasına kaydedildi.")


if __name__ == "__main__":
    main()
