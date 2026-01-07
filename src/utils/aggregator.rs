use anyhow::Result;
use petgraph::graph::{Graph, NodeIndex};
use petgraph::algo::astar;
use std::collections::HashMap;

/// A simple pool model: swapping `amount` of `from` produces `rate(amount)` * amount of `to`.
#[derive(Debug, Clone)]
struct Pool {
    dex: &'static str,
    from: &'static str,
    to: &'static str,
    base_rate: f64,   // base conversion rate: 1 from => base_rate to (ignores slippage)
    liquidity: f64,   // higher liquidity -> less price impact
}

/// Given part_amount, returns effective rate (to_amount / from_amount) for that single part.
/// This is a toy slippage model: rate decreases linearly with amount / liquidity.
impl Pool {
    fn rate_for_amount(&self, amount: f64) -> f64 {
        // Prevent division by zero and negative rates.
        if self.liquidity <= 0.0 { return 0.0; }

        // simple linear impact: impact = amount / liquidity * impact_coeff
        let impact_coeff = 0.8; // tune: 0.8 means significant impact for small liquidity
        let impact = (amount / self.liquidity) * impact_coeff;

        let effective = self.base_rate * (1.0 - impact);
        // clamp to a tiny positive number to avoid zero/negative rates
        effective.max(1e-12)
    }
}

/// Node in layered graph = (token, layer)
#[derive(Debug, Clone)]
struct Node {
    token: &'static str,
    layer: usize,
}

fn mock_pools() -> Vec<Pool> {
    vec![
        Pool { dex: "Uniswap",   from: "DAI",  to: "WETH", base_rate: 0.00062, liquidity: 1_000_000.0 },
        Pool { dex: "Sushi",     from: "DAI",  to: "WETH", base_rate: 0.00060, liquidity: 800_000.0 },
        Pool { dex: "Balancer",  from: "DAI",  to: "WETH", base_rate: 0.00063, liquidity: 300_000.0 },
        Pool { dex: "Curve",     from: "DAI",  to: "USDC", base_rate: 1.0,      liquidity: 5_000_000.0 },
        Pool { dex: "Uniswap",   from: "USDC", to: "WETH", base_rate: 0.00061, liquidity: 1_200_000.0 },
        // allow reverse edges with approximate inverse rate (toy)
        Pool { dex: "Uniswap",   from: "WETH", to: "DAI",  base_rate: 1.0 / 0.00062, liquidity: 1_000_000.0 },
        Pool { dex: "Sushi",     from: "WETH", to: "DAI",  base_rate: 1.0 / 0.00060, liquidity: 800_000.0 },
    ]
}

/// Build a layered graph with (N+1) layers (0..=N). Each edge consumes one part.
/// Edge weight = -ln(rate_for_amount(part_amount)) so shortest path maximizes product(rate).
fn build_layered_graph(
    pools: &[Pool],
    tokens: &[&'static str],
    parts: usize,
    total_amount: f64,
) -> (Graph<Node, f64>, NodeIndex, NodeIndex, HashMap<NodeIndex, Node>) {
    let part_amount = total_amount / parts as f64;

    // We'll create nodes for each (layer, token)
    let mut graph = Graph::<Node, f64>::new();
    let mut node_map: HashMap<(usize, &'static str), NodeIndex> = HashMap::new();
    let mut index_to_node: HashMap<NodeIndex, Node> = HashMap::new();

    for layer in 0..=parts {
        for &token in tokens {
            let nd = Node { token, layer };
            let idx = graph.add_node(nd.clone());
            node_map.insert((layer, token), idx);
            index_to_node.insert(idx, nd);
        }
    }

    // Add edges from layer i -> i+1 for every pool that matches the `from` token.
    for layer in 0..parts {
        for pool in pools {
            let from_idx = node_map[&(layer, pool.from)];
            let to_idx = node_map[&(layer + 1, pool.to)];

            // compute rate for a single part
            let rate = pool.rate_for_amount(part_amount);
            // weight = -ln(rate) (minimize), if rate <= 0 use large weight
            let weight = if rate > 0.0 {
                -rate.ln()
            } else {
                1e9
            };
            // We store weight (f64); we'll also be able to inspect pool via `pool` in outer logic
            graph.add_edge(from_idx, to_idx, weight);
        }

        // Also allow "do nothing / pass-through" edges (i.e., keep token without swapping)
        for &token in tokens {
            let idx_from = node_map[&(layer, token)];
            let idx_to = node_map[&(layer + 1, token)];
            // rate = 1.0 => weight = -ln(1) = 0
            graph.add_edge(idx_from, idx_to, 0.0);
        }
    }

    // start and goal nodes
    let start = node_map[&(0, tokens[0])]; // placeholder; caller should pass actual start token index
    let goal = node_map[&(parts, tokens[0])]; // placeholder; will be replaced by caller too

    (graph, start, goal, index_to_node)
}

/// Run A* (with zero heuristic) to get path that minimizes total weight (-ln(product of rates)).
fn find_best_path(
    graph: &Graph<Node, f64>,
    start: NodeIndex,
    goal: NodeIndex,
) -> Option<(Vec<NodeIndex>, f64)> {
    // zero heuristic: behaves as Dijkstra while returning path
    let heuristic = |_| 0.0_f64;

    if let Some((cost, path)) = astar(graph, start, |n| n == goal, |e| *e.weight(), heuristic) {
        Some((path, cost))
    } else {
        None
    }
}

fn main() -> Result<()> {
    // === Parameters ===
    let pools = mock_pools();
    // tokens we allow in routes (include start & end)
    let tokens = vec!["DAI", "USDC", "WETH"];
    let parts = 10;                // discretize into 10 parts
    let total_amount = 1_000.0;    // e.g., 1000 DAI

    // Choose start & end tokens (these must be in tokens vector)
    let start_token = "DAI";
    let end_token = "WETH";

    // Build graph but we need to map start/goal properly
    let (mut graph, _s, _g, index_to_node) = build_layered_graph(&pools, &tokens, parts, total_amount);

    // find NodeIndex for start (layer 0, start_token) and goal (layer parts, end_token)
    let mut start_idx = None;
    let mut goal_idx = None;
    for (idx, node) in &index_to_node {
        if node.layer == 0 && node.token == start_token {
            start_idx = Some(*idx);
        }
        if node.layer == parts && node.token == end_token {
            goal_idx = Some(*idx);
        }
    }
    let start_idx = start_idx.expect("start token not in graph");
    let goal_idx = goal_idx.expect("end token not in graph");

    // Run pathfinder
    let result = find_best_path(&graph, start_idx, goal_idx);
    if result.is_none() {
        println!("No path found.");
        return Ok(());
    }
    let (path_nodes, total_weight) = result.unwrap();

    // Reconstruct path details: for each step, figure out which pool (if any) was used.
    // We need to inspect edges along the path to know which pool was used.
    // We'll traverse sequential node pairs.
    let part_amount = total_amount / parts as f64;
    let mut current_amount = total_amount;
    let mut outputs: Vec<(usize, &str, &str, f64)> = Vec::new(); // (part_index, from, to, out_amount)

    for window in path_nodes.windows(2) {
        let a = window[0];
        let b = window[1];
        let node_a = &graph[a];
        let node_b = &graph[b];

        // find the edge and deduce how much output it gives (if it's a real swap)
        if node_a.token == node_b.token {
            // pass-through (no swap)
            // nothing changes
            outputs.push((node_a.layer, node_a.token, node_b.token, part_amount));
        } else {
            // find which pool between token pair gives the edge weight
            // Determine which pool would produce the rate used in the graph (approx).
            let mut matched = None;
            for pool in &pools {
                if pool.from == node_a.token && pool.to == node_b.token {
                    let rate = pool.rate_for_amount(part_amount);
                    let weight = -rate.ln();
                    // find an edge with almost-equal weight
                    if let Some(edge) = graph.find_edge(a, b) {
                        let edge_weight = *graph.edge_weight(edge).unwrap();
                        if (edge_weight - weight).abs() < 1e-9 || edge_weight == 0.0 {
                            matched = Some((pool, rate));
                            break;
                        }
                        // allow small tolerance
                        if (edge_weight - weight).abs() < 1e-3 {
                            matched = Some((pool, rate));
                            break;
                        }
                    }
                }
            }

            if let Some((pool, rate)) = matched {
                let out_amount = part_amount * rate;
                outputs.push((node_a.layer, pool.dex, pool.to, out_amount));
                current_amount = current_amount - part_amount + out_amount; // running total (approx)
            } else {
                // fallback: unknown edge (maybe pass-through disguised)
                outputs.push((node_a.layer, node_a.token, node_b.token, part_amount));
            }
        }
    }

    // Compute final output by multiplying rates along swapped edges and keeping passthroughs
    // Simpler: simulate multiplying only swap edges
    let mut final_amount = 0.0;
    // We can compute end amount by starting at 0 and adding outputs only for the last layer token equal to end_token
    // But easier: simulate sequentially: start amount = total_amount, then for each part follow swaps
    // We'll compute final amount by summing outputs that reached end token at final layer.
    // Build mapping layer->token amounts accumulated through path
    // Simpler for this minimal example: compute product of rates across swaps encountered on a single path of length parts
    // We'll compute by starting with amount_in = total_amount and stepping per part:
    let mut amount_at_prev_token = total_amount;
    // But note our graph represents routing of parts; we can compute final by summing per-part outputs that reach end at final layer
    // Let's compute by taking outputs vector and summing those entries that ended up as end_token at layer <-> final
    let mut sum_to_end = 0.0;
    // For each entry in outputs where to == end_token and layer == parts-1 or similar
    // We'll do robust: simulate forwarding per part: each part starts as part_amount, then for each step in path_nodes that belongs to that part we track transformations.
    // For minimal clarity, just compute final by multiplying rates along the path from start_idx to goal_idx:
    // find the product of rates for edges where token changed
    let mut prod = 1.0;
    for window in path_nodes.windows(2) {
        let a = window[0];
        let b = window[1];
        let na = &graph[a];
        let nb = &graph[b];
        if na.token != nb.token {
            // pick corresponding pool with matching tokens and compute rate for part_amount
            if let Some(pool) = pools.iter().find(|p| p.from == na.token && p.to == nb.token) {
                prod *= pool.rate_for_amount(part_amount);
            } else {
                // unknown, treat as 1
                prod *= 1.0;
            }
        }
    }
    // Because our path is across `parts` layers, product here is for a *single* part chain.
    // Final output for all parts = sum over parts routed to end token, but in our layered modeling each part follows same sequence of token transitions (maybe with pass-throughs),
    // For this minimal example, assume all parts follow that path -> final_amount = parts * part_amount * prod.
    final_amount = parts as f64 * part_amount * prod;

    println!("=== Best path (layered nodes) ===");
    for idx in &path_nodes {
        let n = &graph[*idx];
        println!("layer {:>2} -> token {}", n.layer, n.token);
    }
    println!("total_weight (sum -ln(rate)) = {:.6}", total_weight);
    println!("Assuming each part follows the path, final output (approx) = {:.8} {}", final_amount, end_token);
    println!("\nPer-part swaps observed (first few entries):");
    for (i, (layer, dex_or_from, to, out)) in outputs.iter().enumerate() {
        println!("part idx {:>2} | layer {:>2} | via {:<8} -> {:<6} | out {:.6}", i, layer, dex_or_from, to, out);
    }

    Ok(())
}