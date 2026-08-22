use csv::{ReaderBuilder, Trim};
use tokio::sync::RwLock;
use tokio::signal;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use dotenvy::dotenv;
use std::collections::VecDeque;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::env;
use serde_json::Value;
use futures::stream::StreamExt;
use tokio::net::TcpListener;
use tokio::io::AsyncReadExt;
use tokio::task::JoinHandle;
use std::sync::Arc;
use std::collections::HashMap;
use once_cell::sync::Lazy;
use std::net::SocketAddr;
use tokio::io::AsyncWriteExt;
type HmacSha256 = Hmac<Sha256>;
use arraydeque::{ArrayDeque, Wrapping};

const FAKE_KEY: &str = "fake_key";

const ARGS_AMOUNT: usize = 34;

const ORDER_TYPES: [&str; 2] = ["MARKET", "LIMIT"];

const BROKER_BINANCE: Broker = Broker { name: "binance", stream_url: "wss://stream.binance.com:9443/stream?", api_url: "https://api.binance.com/api/v3/klines?" };

const MAX_SIZE_AMOUNT_BOUGHT: usize = 128;

const MAX_SIZE_PRICE_HISTORY: usize = 512; // Must be a power of 2

#[derive(Deserialize, Serialize)]
struct KlineData {
    stream: String,
    data: Kline,
}

#[derive(Deserialize, Serialize)]
struct Kline {
    e: String,
    E: u64,
    s: String,
    k: KlineInfo,
}

#[derive(Deserialize, Serialize)]
struct KlineInfo {
    t: u64,
    T: u64,
    s: String,
    i: String,
    f: u64,
    L: u64,
    o: String,
    c: String,
    h: String,
    l: String,
    v: String,
    n: u64,
    x: bool,
    q: String,
    V: String,
    Q: String,
    B: String,
}

#[derive(Serialize)]
struct Order {
    symbol: String,
    side: String,
    r#type: String,
    quantity: String,
    timestamp: u64,
    recv_window: u64,
    signature: String,
}

struct Broker {
    name: &'static str,
    stream_url: &'static str,
    api_url: &'static str,
}

#[derive(Clone)]
struct AmountBought {
    amount: f64,
    price: f64,
}

#[derive(Default)]
struct RemoteControlServer {
    trading_bots: Vec<Arc<RwLock<TradingBot>>>,
    handles: Vec<JoinHandle<()>>,
    parameters_to_index_map: HashMap<String, usize>,
    args: Vec<String>,
}

static INDEX_STORE: Lazy<Arc<RwLock<IndexStore>>> = Lazy::new(|| {
    Arc::new(RwLock::new(IndexStore {index: HashMap::new()}))
});

static REMOTE_CONTROL_SERVER: Lazy<Arc<RwLock<RemoteControlServer>>> = Lazy::new(|| {
    Arc::new(RwLock::new(RemoteControlServer {trading_bots: Vec::new(), handles: Vec::new(), parameters_to_index_map: HashMap::new(), args: Vec::new()}))
});

impl RemoteControlServer {
    async fn terminate_thread(&mut self, index: usize) {
        if let Some(handle) = self.handles.get_mut(index) {
            handle.abort();
            self.handles.remove(index);
            let args_joined = &self.args[index];
            self.parameters_to_index_map.remove(args_joined.as_str());
        }
        else {
            println!("Thread not found");
        }
    }
}

struct IndexStore {
    index: HashMap<String, Vec<usize>>,
}

impl IndexStore {
    fn insert_index(&mut self, api_key: &str, index: usize) {
        if self.index.contains_key(api_key) {
            let mut temporary_index = self.index.get(api_key).expect("Index not found").to_vec();
            temporary_index.push(index);
            self.index.insert(api_key.to_string(), temporary_index);            
        }
        else {
            self.index.insert(api_key.to_string(), Vec::from([index]));
        }
    }

    fn get_index(&self, api_key: &str) -> Vec<usize> {
        self.index.get(api_key).cloned().unwrap_or_default()
    }
}

struct TradingBot {
    ema_short_period: usize,
    ema_long_period: usize,
    bollinger_period: usize,
    signal_period: usize,
    short_ema: f64,
    long_ema: f64,
    rsi: f64,
    macd: f64,
    signal: f64,
    upper_band: f64,
    lower_band: f64,
    tenkan_period: usize,  // 9-period high/low average
    kijun_period: usize,   // 26-period high/low average
    senkou_span_b_period: usize, // 52-period high/low average
    chikou_span_period: usize, // 26-period closing price
    tenkan_sen: f64,
    kijun_sen: f64,
    senkou_span_a: f64,
    senkou_span_b: f64,
    chikou_span: f64,
    profit: f64,
    index: usize,
    price_history: Arc<RwLock<ArrayDeque<f64, MAX_SIZE_PRICE_HISTORY>>>,
    volume_history: Arc<RwLock<ArrayDeque<f64, MAX_SIZE_PRICE_HISTORY>>>,
    cumulative_vp: f64,  
    cumulative_volume: f64, 
    vwap: f64,
    amount_bought: Arc<RwLock<VecDeque<AmountBought>>>, 
    amount_bought_most_recent: Option<AmountBought>,
    last_bought_timestamp: u64,
    api_key: String,
    secret_key: String,
    broker: &'static Broker,
    simulation_mode: bool,
    symbol: String,
    quantity_value: f64,
    stop_loss_partial: f64,
    stop_loss_lower_half_average: f64,
    stop_loss_last: f64,
    take_profit_partial: f64,
    take_profit_lower_half_average: f64,
    take_profit_last: f64,
    threshold: f64,
    sensitivity_buy: f64,
    sensitivity_sell: f64,
    ema_exponent: f64,
    bollinger_exponent: f64,
    macd_exponent: f64,
    rsi_exponent: f64,
    vwap_exponent: f64,
    ichimoku_exponent: f64,
    selling_exponent: f64,
    order_type: String,
}

impl Clone for TradingBot {
    fn clone(&self) -> Self {
        TradingBot {
            ema_short_period: self.ema_short_period,
            ema_long_period: self.ema_long_period,
            bollinger_period: self.bollinger_period,
            signal_period: self.signal_period,
            short_ema: self.short_ema,
            long_ema: self.long_ema,
            rsi: self.rsi,
            macd: self.macd,
            signal: self.signal,
            upper_band: self.upper_band,
            lower_band: self.lower_band,
            tenkan_period: self.tenkan_period,
            kijun_period: self.kijun_period,
            senkou_span_b_period: self.senkou_span_b_period,
            chikou_span_period: self.chikou_span_period,
            tenkan_sen: self.tenkan_sen,
            kijun_sen: self.kijun_sen,
            senkou_span_a: self.senkou_span_a,
            senkou_span_b: self.senkou_span_b,
            chikou_span: self.chikou_span,
            profit: self.profit,
            index: self.index,
            price_history: Arc::clone(&self.price_history),
            volume_history: Arc::clone(&self.volume_history),
            cumulative_vp: self.cumulative_vp,
            cumulative_volume: self.cumulative_volume,
            vwap: self.vwap,
            amount_bought: Arc::clone(&self.amount_bought),
            amount_bought_most_recent: self.amount_bought_most_recent.clone(),
            last_bought_timestamp: self.last_bought_timestamp,
            api_key: self.api_key.clone(),
            secret_key: self.secret_key.clone(),
            broker: self.broker, // Note: this is a static reference, so it's okay to just copy it
            simulation_mode: self.simulation_mode,
            symbol: self.symbol.clone(),
            quantity_value: self.quantity_value,
            stop_loss_partial: self.stop_loss_partial,
            stop_loss_lower_half_average: self.stop_loss_lower_half_average,
            stop_loss_last: self.stop_loss_last,
            take_profit_partial: self.take_profit_partial,
            take_profit_lower_half_average: self.take_profit_lower_half_average,
            take_profit_last: self.take_profit_last,
            threshold: self.threshold,
            sensitivity_buy: self.sensitivity_buy,
            sensitivity_sell: self.sensitivity_sell,
            ema_exponent: self.ema_exponent,
            bollinger_exponent: self.bollinger_exponent,
            macd_exponent: self.macd_exponent,
            rsi_exponent: self.rsi_exponent,
            vwap_exponent: self.vwap_exponent,
            ichimoku_exponent: self.ichimoku_exponent,
            selling_exponent: self.selling_exponent,
            order_type: self.order_type.clone(),
        }
    }
}

impl TradingBot {
    pub fn new(price_history: Arc<RwLock<ArrayDeque<f64, MAX_SIZE_PRICE_HISTORY>>>, volume_history: Arc<RwLock<ArrayDeque<f64, MAX_SIZE_PRICE_HISTORY>>>, index: usize, ema_short_period: usize, ema_long_period: usize, bollinger_period: usize, signal_period: usize, api_key: String, secret_key: String, broker: &'static Broker, simulation_mode: bool, symbol: String, quantity_value: f64, stop_loss_partial: f64, stop_loss_lower_half_average: f64, stop_loss_last: f64, take_profit_partial: f64, take_profit_lower_half_average: f64, take_profit_last: f64, threshold: f64, sensitivity_buy: f64, sensitivity_sell: f64, ema_exponent: f64, bollinger_exponent: f64, macd_exponent: f64, rsi_exponent: f64, vwap_exponent: f64, ichimoku_exponent: f64, selling_exponent: f64, order_type: String) -> Self {
        Self {
            ema_short_period,
            ema_long_period,
            bollinger_period,
            signal_period,
            short_ema: 0.0,
            long_ema: 0.0,
            rsi: 0.0,
            macd: 0.0,
            signal: 0.0,
            upper_band: 0.0,
            lower_band: 0.0,
            profit: 0.0,
            index,
            price_history,
            volume_history,
            cumulative_vp: 0.0,
            cumulative_volume: 0.0,
            vwap: 0.0,
            tenkan_period: 0,  // 9-period high/low average
            kijun_period: 0,   // 26-period high/low average
            senkou_span_b_period: 0, // 52-period high/low average
            chikou_span_period: 0, // 26-period closing price
            tenkan_sen: 0.0,
            kijun_sen: 0.0,
            senkou_span_a: 0.0,
            senkou_span_b: 0.0,
            chikou_span: 0.0,
            amount_bought: Arc::new(RwLock::new(VecDeque::with_capacity(MAX_SIZE_AMOUNT_BOUGHT))),
            amount_bought_most_recent: None,
            last_bought_timestamp: 0,
            api_key,
            secret_key,
            broker,
            simulation_mode,
            symbol,
            quantity_value,
            stop_loss_partial,
            stop_loss_lower_half_average,
            stop_loss_last,
            take_profit_partial,
            take_profit_lower_half_average,
            take_profit_last,
            threshold,
            sensitivity_buy,
            sensitivity_sell,
            ema_exponent,
            bollinger_exponent,
            macd_exponent,
            rsi_exponent,
            vwap_exponent,
            ichimoku_exponent,
            selling_exponent,
            order_type,
        } 
    }

    async fn define_short_and_long_ema(&mut self) {
        let data = self.price_history.read().await;
        if data.is_empty() || self.ema_long_period == 0 || self.ema_short_period == 0 {
            return;
        }
        let k = 2.0 / (self.ema_long_period as f64 + 1.0); // Smoothing factor
        let mut ema_long = data[0]; // Initialize EMA with the first data point
        for price in data.iter().skip(1) { // Iterate through the remaining data
            ema_long = price * k + ema_long * (1.0 - k);
        }
        let k = 2.0 / (self.ema_short_period as f64 + 1.0); // Smoothing factor
        let mut ema_short = data[0]; // Initialize EMA with the first data point
        for price in data.iter().skip(1) { // Iterate through the remaining data
            ema_short = price * k + ema_short * (1.0 - k);
        }

        self.short_ema = ema_short;
        self.long_ema = ema_long;
    }

    async fn define_vwap(&mut self) {
        let data = self.price_history.read().await;
        let volume_data = self.volume_history.read().await;
        if data.is_empty() || volume_data.is_empty() {
            return;
        }
        for i in 0..data.len() {
            let (price, volume) = (data[i], volume_data[i]);
            self.cumulative_vp += price * volume;
            self.cumulative_volume += volume;
        }
        self.vwap = self.cumulative_vp / self.cumulative_volume;
    }

    async fn init(&mut self) {
        self.define_short_and_long_ema().await;
        self.define_vwap().await;
    }

    async fn push_price(&mut self, new_price: f64, new_volume: f64) {
        let mut history = self.price_history.write().await;

        let mut removed_price: std::option::Option<f64> = None;
        
        // Add new price to history
        history.push_back(new_price);
        while history.len() > self.ema_long_period {
            removed_price = history.pop_front();
        }
        let history_len = history.len();

        drop(history);
        
        if let Some(removed_price) = removed_price {
            self.vwap = self.calculate_vwap(new_price, new_volume, removed_price).await;
        }

        let history = self.price_history.read().await;

        if history_len == self.ema_long_period {

            let short_multiplier = 2.0 / (self.ema_short_period as f64 + 1.0);
            self.short_ema = (new_price - self.short_ema) * short_multiplier + self.short_ema;

            let long_multiplier = 2.0 / (self.ema_long_period as f64 + 1.0);
            self.long_ema = (new_price - self.long_ema) * long_multiplier + self.long_ema;


            (self.upper_band, self.lower_band) = self.calculate_bollinger_bands_from_data(history_len, self.bollinger_period, &history);
    
            (self.macd, self.signal) = self.calculate_macd(history_len, self.ema_short_period, self.ema_long_period, self.signal_period, &history).await;

            (self.tenkan_sen, self.kijun_sen, self.senkou_span_a, self.senkou_span_b, self.chikou_span) = self.update_ichimoku_from_data(&history).await;
        }

        let mut gains:f64 = 0.0;
        let mut losses:f64 = 0.0;

        for i in 1..history_len {
            let change = history[i] - history[i - 1];
            if change > 0.0 {
                gains += change;
            } else {
                losses -= change;
            }
        }
        let avergage_gain = gains / history_len as f64;
        let average_loss = losses / history_len as f64;
        if average_loss == 0.0 {
            self.rsi = 100.0;
        }
        else {
            self.rsi = 100.0 - (100.0 / (1.0 + (avergage_gain / average_loss)));
        }
    }
     async fn calculate_macd(
        &self,
        history_len: usize,
        short_period: usize,
        long_period: usize,
        signal_period: usize,
        history_price_vec: &tokio::sync::RwLockReadGuard<'_, ArrayDeque<f64, MAX_SIZE_PRICE_HISTORY>>,
    ) -> (f64, f64) {
        if history_len < long_period {
            println!("Not enough data"); // Not enough data
            return (0.0, 0.0);
        }
    
        let short_k = 2.0 / (short_period as f64 + 1.0);
        let long_k = 2.0 / (long_period as f64 + 1.0);
        let signal_k = 2.0 / (signal_period as f64 + 1.0);
    
        let mut short_ema = history_price_vec[0];
        let mut long_ema = history_price_vec[0];
        let mut macd_values = Vec::with_capacity(signal_period);
    
        // Compute rolling EMAs
        for &price in history_price_vec.iter() {
            short_ema = price * short_k + short_ema * (1.0 - short_k);
            long_ema = price * long_k + long_ema * (1.0 - long_k);
            let macd = short_ema - long_ema;
            macd_values.push(macd);
        }
    
        // Compute signal line EMA
        let mut signal_ema = macd_values[0];
        for &macd in macd_values.iter().skip(1) {
            signal_ema = macd * signal_k + signal_ema * (1.0 - signal_k);
        }
    
        let macd = *macd_values.last().unwrap_or(&0.0);
        (macd, signal_ema)
    }

    fn calculate_bollinger_bands_from_data(
        &self,
        length: usize,
        period: usize,
        data: &tokio::sync::RwLockReadGuard<'_, ArrayDeque<f64, MAX_SIZE_PRICE_HISTORY>>,
    ) -> (f64, f64) {
        if length < period {
            println!("Not enough data");
            return (0.0, 0.0); 
        }
    
        let mut sum = 0.0;
        let mut sum_sq = 0.0;
        let mut count = 0;
    
        for &price in data.iter().rev().take(period) {
            sum += price;
            sum_sq += price * price;
            count += 1;
        }
    
        let mean = sum / count as f64;
        let variance = (sum_sq / count as f64) - (mean * mean);
        let std_dev = variance.sqrt();
    
        let upper_band = mean + 2.0 * std_dev;
        let lower_band = mean - 2.0 * std_dev;
        
        (upper_band, lower_band)
    }

    async fn calculate_vwap(&mut self, price: f64, volume: f64, removed_price: f64) -> f64 {
        
        let mut volume_history = self.volume_history.write().await;
        
        let removed_volume = volume_history.pop_front().unwrap();
        self.cumulative_vp -= removed_price * removed_volume;
        self.cumulative_volume -= removed_volume;
    
        volume_history.push_back(volume);
        self.cumulative_vp += price * volume;
        self.cumulative_volume += volume;

        self.cumulative_vp / self.cumulative_volume
    }

    async fn update_ichimoku_from_data(&self, data: &tokio::sync::RwLockReadGuard<'_, ArrayDeque<f64, MAX_SIZE_PRICE_HISTORY>>) -> (f64, f64, f64, f64, f64) {

        let get_high_low_avg = |period: usize| -> f64 {
            // Single allocation-free pass: fold high and low together instead of
            // collecting a throwaway Vec and iterating it twice.
            let (high, low) = data.iter().rev().take(period).fold(
                (f64::NEG_INFINITY, f64::INFINITY),
                |(hi, lo), &v| (hi.max(v), lo.min(v)),
            );
            (high + low) / 2.0
        };

        let tenkan_sen = get_high_low_avg(self.tenkan_period);
        let kijun_sen = get_high_low_avg(self.kijun_period);
        let senkou_span_a = (self.tenkan_sen + self.kijun_sen) / 2.0;
        let senkou_span_b = get_high_low_avg(self.senkou_span_b_period);
        let chikou_span = *data.iter().rev().nth(self.chikou_span_period).unwrap();

        return (tenkan_sen, kijun_sen, senkou_span_a, senkou_span_b, chikou_span);
    }

    async fn trade(&mut self, current_price: f64, quantity: f64) -> Option<(&str , String)> { 
        
        let upper_half_average = self.get_upper_half_average().await;
        let lower_half_average = self.get_lower_half_average().await;
        let amount_b = self.amount_bought.read().await;
        if !amount_b.is_empty() {
            let amount_b_r = self.amount_bought_most_recent.as_ref().unwrap();
            let amount_b_r_price = amount_b_r.price;
            let amount_b_zero = amount_b[0].amount; 
            let amount_b_zero_price = amount_b[0].price;
            drop(amount_b);

            if current_price < amount_b_r_price * (1.0 - self.stop_loss_last) { // Stop loss
                self.sell(current_price, f64::MAX).await;
                //self.sell_price = 0.0;
    
                return Some(("SELL", format!("{}", f64::MAX)));
            }
    
            if current_price < amount_b_zero_price * (1.0 - self.stop_loss_partial) { // Stop loss
                self.sell(current_price, amount_b_zero).await;
                //self.sell_price = 0.0;
    
                return Some(("SELL", format!("{}", amount_b_zero))); 
            }

            if current_price > amount_b_r_price * (1.0 + self.take_profit_last) { // Take profit
                self.sell(current_price, f64::MAX).await;
    
                return Some(("SELL", format!("{}", f64::MAX)));
            }
    
            if current_price > amount_b_zero_price * (1.0 + self.take_profit_partial) { // Take profit
                self.sell(current_price, amount_b_zero).await;
    
                return Some(("SELL", format!("{}", amount_b_zero))); 
            }
        }
        else{
            drop(amount_b);
        }

        if lower_half_average < current_price * (1.0 - self.stop_loss_lower_half_average) { // Stop loss
            self.sell(current_price, f64::MAX).await;

            return Some(("SELL", format!("{}", f64::MAX)));
        }

        if lower_half_average > current_price * (1.0 + self.take_profit_lower_half_average) { // Take profit
            self.sell(current_price, f64::MAX).await;

            return Some(("SELL", format!("{}", f64::MAX)));
        }

        let mut buy_points = 0.0;
        let mut sell_points = 0.0;
    
        // EMA crossover (dynamic scaling)
        buy_points += (self.long_ema / self.short_ema).max(0.0).powf(self.ema_exponent) * (1.0 + self.sensitivity_buy);
        sell_points += (self.short_ema / self.long_ema).max(0.0).powf(self.ema_exponent) * (1.0 + self.sensitivity_sell);
    
        // Bollinger Bands (dynamic scaling)
        buy_points += (self.lower_band / current_price).max(0.0).powf(self.bollinger_exponent) * (1.0 + self.sensitivity_buy);
        sell_points += (current_price / self.upper_band).max(0.0).powf(self.bollinger_exponent) * (1.0 + self.sensitivity_sell);
    
        // MACD (dynamic scaling)
        buy_points += (self.macd / self.signal).max(0.0).powf(self.macd_exponent) * (1.0 + self.sensitivity_buy);
        sell_points += (self.signal / self.macd).max(0.0).powf(self.macd_exponent) * (1.0 + self.sensitivity_sell);
    
        // RSI (dynamic scaling)
        buy_points += ((((30.0 - self.rsi) / 120.0) + 1.0).max(0.0) / 10.0).powf(self.rsi_exponent) * (1.0 + self.sensitivity_buy); // Scale points for RSI below 30
        sell_points += ((((self.rsi - 70.0) / 120.0) + 1.0).max(0.0) / 10.0).powf(self.rsi_exponent) * (1.0 + self.sensitivity_sell); // Scale points for RSI above 70

        // VWAP (dynamic scaling)
        buy_points += (self.vwap / current_price).max(0.0).powf(self.vwap_exponent) * (1.0 + self.sensitivity_buy);
        sell_points += (current_price / self.vwap).max(0.0).powf(self.vwap_exponent) * (1.0 + self.sensitivity_sell);

        // Ichimoku (dynamic scaling)
        let cloud_top = self.senkou_span_a.max(self.senkou_span_b);
        let cloud_bottom = self.senkou_span_a.min(self.senkou_span_b);
        buy_points += (current_price / cloud_top).max(0.0).powf(self.ichimoku_exponent) * (1.0 + self.sensitivity_buy);
        sell_points += (cloud_bottom / current_price).max(0.0).powf(self.ichimoku_exponent) * (1.0 + self.sensitivity_sell);

       sell_points += (current_price / upper_half_average).max(0.0).powf(self.selling_exponent);
    
        let total_points = buy_points + sell_points;
        let profit_threshold = total_points * self.threshold;

        if (buy_points - sell_points).abs() > profit_threshold {
            if buy_points > sell_points {
                self.buy(current_price, quantity).await;
                return Some(("BUY", format!("{}", quantity)));
            } else if sell_points > buy_points  {
                if !self.amount_bought.read().await.is_empty() {
                    self.sell(current_price, quantity).await;
                    return Some(("SELL", format!("{}", quantity)));
                }
            }
        }
        None
    }

    async fn sell(&mut self, current_price: f64, quantity: f64) {
        let mut amount_b = self.amount_bought.write().await;
        let mut amount_to_sell = quantity;
        while amount_to_sell > 0.0 {
            if amount_b.is_empty() {
                break;
            }
            if amount_b[0].amount <= amount_to_sell {
                amount_to_sell -= amount_b[0].amount;
                self.profit += (current_price - amount_b[0].price) * amount_b[0].amount;
                amount_b.pop_front();
            } else {
                amount_b[0].amount -= amount_to_sell;
                self.profit += (current_price - amount_b[0].price) * amount_to_sell;
                break;
            }
        }
    }

    async fn buy(&mut self, current_price: f64, quantity: f64) {
        if self.amount_bought.read().await.len() < MAX_SIZE_AMOUNT_BOUGHT {
            let new_buy: AmountBought = AmountBought { amount: quantity, price: current_price };
            let new_buy_clone = new_buy.clone();
            self.amount_bought.write().await.push_back(new_buy);
            self.amount_bought_most_recent = Some(new_buy_clone);
            self.sort_amount_bought().await;
            //self.profit -= current_price * quantity;   
        }
    }

    async fn get_lower_half_average(&self) -> f64 {
        let amount_b = self.amount_bought.read().await;
        let len = amount_b.len();
        let sum: f64 = amount_b.iter().rev().take(len / 2).map(|x| x.price).sum();
        sum / (len / 2) as f64
    }

    async fn get_upper_half_average(&self) -> f64 {
        let amount_b = self.amount_bought.read().await;
        let len = amount_b.len();
        let sum: f64 = amount_b.iter().take(len / 2).map(|x| x.price).sum();
        sum / (len / 2) as f64
    }
    
    async fn sort_amount_bought(&mut self) {
        let mut amount_b = self.amount_bought.write().await;
        let mut vec: Vec<_> = amount_b.drain(..).collect();
        vec.sort_by(|a, b| a.price.partial_cmp(&b.price).unwrap());
        *amount_b = VecDeque::from(vec);
    }
}

#[tokio::main]
async fn main() {
    clearscreen::clear().expect("Failed to clear screen");
    dotenv().ok();

    let args: Vec<String> = env::args().skip(1).collect::<Vec<String>>();
    let arg_length = args.len();
        if arg_length % ARGS_AMOUNT != 0 {
        println!("Usage: <broker> <symbol> <sensitivity_buy> <sensitivity_sell> <threshold> <stop_loss_partial> <stop_loss_lower_half_average> <stop_loss_last> <take_profit_partial> <take_profit_lower_half_average> <take_profit_last> <interval> <measurement> <short_period> <long_period> <bollinger_period> <signal_period> <tenkanji_period> <kijun_period> <senkou_span_b_period> <chikou_span_period> <quantity> <ema_exponent> <bollinger_exponent> <macd_exponent> <rsi_exponent> <vwap_exponent> <ichimoku_exponent> <selling_exponent> <api_key> <secret_key> <simulation_mode> <order_type>");
        return;
    }
    let args_count: usize = arg_length / ARGS_AMOUNT;

    for i in 0..args_count {
        
        let args_slice: Vec<String> = args[(ARGS_AMOUNT * i)..(ARGS_AMOUNT * (i + 1))].to_vec();

        let broker: &Broker = match args_slice[0].to_lowercase().as_str() {
            "binance" => &BROKER_BINANCE,
            _ => &BROKER_BINANCE
        };
            
        let symbol: String = args_slice[1].to_uppercase();
            
        let sensitivity_buy: f64 = args_slice[2].parse().unwrap();
        let sensitivity_sell: f64 = args_slice[3].parse().unwrap();
        let threshold: f64 = args_slice[4].parse().unwrap();

        let stop_loss_partial: f64 = args_slice[5].parse().unwrap();
        let stop_loss_lower_half_average: f64 = args_slice[6].parse().unwrap();
        let stop_loss_last: f64 = args_slice[7].parse().unwrap();
        let stop_loss_trailing_start: f64 = args_slice[8].parse().unwrap();
        let stop_loss_trailing_end: f64 = args_slice[9].parse().unwrap();

        let take_profit_partial: f64 = args_slice[10].parse().unwrap();
        let take_profit_lower_half_average: f64 = args_slice[11].parse().unwrap();
        let take_profit_last: f64 = args_slice[12].parse().unwrap();
        let take_profit_trailing_start: f64 = args_slice[13].parse().unwrap();
        let take_profit_trailing_end: f64 = args_slice[14].parse().unwrap();
        
        let interval: u64 = args_slice[15].parse().unwrap();
        let interval_measurament: &str = args_slice[16].as_str();
        
        let ema_short_period: usize = args_slice[17].parse().unwrap();
        let ema_long_period: usize = args_slice[18].parse().unwrap();
        if ema_long_period >= MAX_SIZE_PRICE_HISTORY {
            println!("Long period({}) must be less than the maximum size of the price history({}).", ema_long_period, MAX_SIZE_PRICE_HISTORY);
            //long_period = MAX_SIZE_PRICE_HISTORY;
        }
        if ema_short_period > ema_long_period || ema_short_period >= MAX_SIZE_PRICE_HISTORY {
            println!("Short period({}) must be equal or less than long period({}), and less than the maximum size of the price history({}).", ema_short_period, ema_long_period, MAX_SIZE_PRICE_HISTORY);
            return;
            //short_period = long_period / 4;
        }
        let bollinger_period: usize = args_slice[19].parse().unwrap();
        let signal_period: usize = args_slice[20].parse().unwrap();

        if signal_period > ema_short_period {
            println!("Signal period({}) must be equal or less than short period({}).", signal_period, ema_short_period);
            return;
        }

        let tenkan_period: usize = args_slice[21].parse().unwrap();  // 9-period high/low average
        let kijun_period: usize = args_slice[22].parse().unwrap();   // 26-period high/low average
        let senkou_span_b_period: usize = args_slice[23].parse().unwrap(); // 52-period high/low average
        let chikou_span_period: usize = args_slice[24].parse().unwrap(); // 26-period closing price

        if tenkan_period > ema_long_period || kijun_period > ema_long_period || senkou_span_b_period > ema_long_period || chikou_span_period > ema_long_period {
            println!("Tenkan_period, kijun_period, senkou_span_b_period, and chikou_span_period must be equal or less than long period({}).", ema_long_period);
            return;
        }

        let quantity_value: f64 = match args_slice[25].parse() {
            Ok(num) => num,
            Err(_) => {
                println!("Invalid quantity. Please enter a number.");
                return;
            }
        };

        let ema_exponent: f64 = args_slice[26].parse().unwrap();
        let bollinger_exponent: f64 = args_slice[27].parse().unwrap();
        let macd_exponent: f64 = args_slice[28].parse().unwrap();
        let rsi_exponent: f64 = args_slice[29].parse().unwrap();
        let vwap_exponent: f64 = args_slice[30].parse().unwrap();
        let ichimoku_exponent: f64 = args_slice[31].parse().unwrap();
        let selling_exponent: f64 = args_slice[32].parse().unwrap();

        let api_key: String = FAKE_KEY.to_string();
        let secret_key: String = FAKE_KEY.to_string();
        let simulation_mode: bool = true;
        let order_type: String = args_slice[33].clone().to_uppercase();
            if !ORDER_TYPES.contains(&order_type.as_str()) {
                println!("Invalid order type: {}", order_type);
                return;
            }

        let index: usize = {
            let locked_server_clone  = &*REMOTE_CONTROL_SERVER.read().await;
            locked_server_clone.args.len()
        };

        let price_history: Arc<RwLock<ArrayDeque<f64, MAX_SIZE_PRICE_HISTORY>>> = Arc::new(RwLock::new(ArrayDeque::new()));
        let volume_history: Arc<RwLock<ArrayDeque<f64, MAX_SIZE_PRICE_HISTORY>>> = Arc::new(RwLock::new(ArrayDeque::new()));

        let file_path = format!("./past_data/{}/{}{}/{}-{}{}-2024-07.csv", symbol, interval, interval_measurament, symbol, interval, interval_measurament); 
        print!("Reading data from:\n {}\n", file_path);
        let mut reader = ReaderBuilder::new()
            .trim(Trim::All)
            .from_path(file_path)
            .unwrap();

        let records: Vec<_> = reader.records().take(ema_long_period).collect();

        let mut price_history_locked = price_history.write().await;
        let mut volume_history_locked = volume_history.write().await;

        for candle in records{
            let candle = candle.unwrap();
            let close_price = candle[4].to_string();
            if let Ok(price) = close_price.parse::<f64>() {
                let volume = candle[5].to_string();
                if let Ok(volume) = volume.parse::<f64>() {
                    price_history_locked.push_back(price);
                    volume_history_locked.push_back(volume);
                }
            }
        }

        drop(price_history_locked);
        drop(volume_history_locked);

        let symbol_clone = symbol.clone();
        let order_type_clone = order_type.clone();

        let bot = Arc::new(RwLock::new(TradingBot::new(
            price_history,
            volume_history,
            index,
            ema_short_period,
            ema_long_period,
            bollinger_period,
            signal_period,
            api_key,
            secret_key,
            broker,
            simulation_mode,
            symbol_clone,
            quantity_value,
            stop_loss_partial,
            stop_loss_lower_half_average,
            stop_loss_last,
            take_profit_partial,
            take_profit_lower_half_average,
            take_profit_last,
            threshold,
            sensitivity_buy,
            sensitivity_sell,
            ema_exponent,
            bollinger_exponent,
            macd_exponent,
            rsi_exponent,
            vwap_exponent,
            ichimoku_exponent,
            selling_exponent,
            order_type_clone,
        )));
        
        {
            let server_clone: &Arc<RwLock<RemoteControlServer>> = &*REMOTE_CONTROL_SERVER;
            let mut locked_server_clone  = server_clone.write().await;
            locked_server_clone.trading_bots.push(bot.clone());
        }
        bot.write().await.init().await;

        let mut buy_times: u32 = 0;
        let mut sell_times: u32 = 0;
        let mut buy_quantity: f64 = 0.0;
        let mut sell_quantity: f64 = 0.0;

        let mut locked_bot = bot.write().await;
        let mut price_next: f64 = 0.0;
        let mut volume_next: f64;

        for i in 1..=12 { // I am using 9 with DOGE to test if can be profitable even if the market is down

            let month_string = format!("{:02}", i);

            let file_path = format!("./past_data/{}/{}{}/{}-{}{}-2024-{}.csv", symbol, interval, interval_measurament, symbol, interval, interval_measurament, month_string); // replace with your file path
            let mut reader = ReaderBuilder::new()
                .trim(Trim::All)
                .from_path(file_path)
                .unwrap();

            let records: Vec<_>;
            
            if i == 1 {    
                records = reader.records().skip(ema_long_period).collect();
            }
            else {
                records = reader.records().collect();
            }

            // Iterate over each candle in the response
            for candle in records{
                let candle = candle.unwrap();
                let close_price = candle[4].to_string();
                if let Ok(price) = close_price.parse::<f64>() {
                    price_next = price;
                    let volume = candle[5].to_string();
                    if let Ok(volume) = volume.parse::<f64>() {
                        volume_next = volume;

                        locked_bot.push_price(price_next, volume_next).await;
                        let (side, _quantity_str) = match locked_bot.trade(price, quantity_value).await{
                            Some((side, quantity_str)) => (side, quantity_str),
                            None => ("", String::from("Zero")),
                        };
                        println!("Side: {}, Quantity: {}", side, _quantity_str);
                        if side == "BUY" {
                            buy_times += 1;
                            buy_quantity += quantity_value;
                        } else if side == "SELL" {
                            sell_times += 1;
                            sell_quantity += quantity_value;
                        }
                    }
                }
            }
        }
        println!("Profit before selling everything: {}", locked_bot.profit);
        locked_bot.sell(price_next, f64::MAX).await;
        println!("Profit after selling everything: {}", locked_bot.profit);
        println!("Profit per month: {}", locked_bot.profit / 12.0);
        println!("Sold everything at price: {}", price_next);
        println!("Buyed {} times", buy_times);
        println!("Selled {} times", sell_times);
        println!("Buyed {} quantity", buy_quantity);
        println!("Selled {} quantity", sell_quantity);
    }
}