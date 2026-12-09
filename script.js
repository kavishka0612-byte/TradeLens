/* ============================================================
   KOLATI — Professional Trading Terminal
   Modular vanilla JS architecture
   ============================================================ */

const KOLATI = (() => {
  'use strict';

  /* ============ CONFIG ============ */
  const CFG = {
    BINANCE_REST: 'https://api.binance.com',
    BINANCE_WS: 'wss://stream.binance.com:9443/ws',
    DEFAULT_SYMBOL: 'BTCUSDT',
    DEFAULT_TF: '1h',
    WATCHLIST: [
      'BTCUSDT','ETHUSDT','BNBUSDT','SOLUSDT','XRPUSDT','ADAUSDT',
      'DOGEUSDT','AVAXUSDT','DOTUSDT','LINKUSDT','MATICUSDT','LTCUSDT',
      'ATOMUSDT','UNIUSDT','NEARUSDT','APTUSDT','ARBUSDT','OPUSDT',
      'FILUSDT','INJUSDT','SUIUSDT','SEIUSDT','TIAUSDT','PEPEUSDT'
    ],
    TF_MAP: {
      '1m':'1m','3m':'3m','5m':'5m','15m':'15m','30m':'30m',
      '1h':'1h','2h':'2h','4h':'4h','1d':'1d','1w':'1w','1M':'1M'
    },
    STORAGE_KEY: 'kolati_state_v1'
  };

  /* ============ STATE ============ */
  const state = {
    symbol: CFG.DEFAULT_SYMBOL,
    timeframe: CFG.DEFAULT_TF,
    chartType: 'candle',
    theme: 'dark',
    layout: '1',
    balance: 10000,
    positions: [],
    orders: [],
    history: [],
    alerts: [],
    drawings: [],
    indicators: [],
    smc: { bos:true, choch:true, ob:true, fvg:true, liquidity:true, structure:true },
    watchlist: [...CFG.WATCHLIST],
    tickerData: {},
    charts: [],
    currentTool: 'cursor',
    drawingLocked: false,
    undoStack: [],
    redoStack: []
  };

  /* ============ UTILS ============ */
  const $ = (s, p=document) => p.querySelector(s);
  const $$ = (s, p=document) => [...p.querySelectorAll(s)];
  const fmt = (n, d=2) => n==null||isNaN(n)?'—':Number(n).toLocaleString('en-US',{minimumFractionDigits:d,maximumFractionDigits:d});
  const fmtPrice = p => {
    if(p==null) return '—';
    const n = Number(p);
    if(n>=1000) return fmt(n,2);
    if(n>=1) return fmt(n,3);
    if(n>=0.01) return fmt(n,4);
    return fmt(n,6);
  };
  const fmtVol = v => {
    if(!v) return '—';
    if(v>=1e9) return (v/1e9).toFixed(2)+'B';
    if(v>=1e6) return (v/1e6).toFixed(2)+'M';
    if(v>=1e3) return (v/1e3).toFixed(2)+'K';
    return v.toFixed(0);
  };
  const now = () => Math.floor(Date.now()/1000);
  const sleep = ms => new Promise(r=>setTimeout(r,ms));

  function toast(msg, type='info', ms=3000){
    const t = $('#toast');
    t.textContent = msg;
    t.className = 'toast ' + type;
    clearTimeout(t._timer);
    t._timer = setTimeout(()=>t.classList.add('hidden'), ms);
  }

  /* ============ STORAGE ============ */
  const Storage = {
    save(){
      try{
        const data = {
          symbol:state.symbol, timeframe:state.timeframe, chartType:state.chartType,
          theme:state.theme, layout:state.layout, balance:state.balance,
          positions:state.positions, orders:state.orders, history:state.history,
          alerts:state.alerts, drawings:state.drawings, indicators:state.indicators,
          smc:state.smc, watchlist:state.watchlist
        };
        localStorage.setItem(CFG.STORAGE_KEY, JSON.stringify(data));
      }catch(e){console.warn('Storage save failed',e)}
    },
    load(){
      try{
        const raw = localStorage.getItem(CFG.STORAGE_KEY);
        if(!raw) return;
        const d = JSON.parse(raw);
        Object.assign(state, d);
      }catch(e){console.warn('Storage load failed',e)}
    }
  };

  /* ============ DATA SERVICE (Binance) ============ */
  const Data = {
    ws: null,
    wsTicker: null,
    reconnectTimer: null,

    async fetchKlines(symbol, interval, limit=500){
      const bi = CFG.TF_MAP[interval];
      if(!bi) throw new Error('Unsupported timeframe');
      const url = `${CFG.BINANCE_REST}/api/v3/klines?symbol=${symbol}&interval=${bi}&limit=${limit}`;
      const r = await fetch(url);
      if(!r.ok) throw new Error('Klines fetch failed: '+r.status);
      const data = await r.json();
      return data.map(k => ({
        time: Math.floor(k[0]/1000),
        open: parseFloat(k[1]),
        high: parseFloat(k[2]),
        low: parseFloat(k[3]),
        close: parseFloat(k[4]),
        volume: parseFloat(k[5])
      }));
    },

    async fetch24h(symbol){
      const r = await fetch(`${CFG.BINANCE_REST}/api/v3/ticker/24hr?symbol=${symbol}`);
      if(!r.ok) throw new Error('Ticker fetch failed');
      return r.json();
    },

    async fetchAllTickers(){
      const r = await fetch(`${CFG.BINANCE_REST}/api/v3/ticker/24hr`);
      if(!r.ok) throw new Error('Tickers fetch failed');
      const all = await r.json();
      const map = {};
      all.forEach(t => map[t.symbol] = t);
      return map;
    },

    subscribeKline(symbol, interval, onCandle, onTrade){
      this.unsubscribeKline();
      const bi = CFG.TF_MAP[interval];
      const stream = `${symbol.toLowerCase()}@kline_${bi}`;
      this.ws = new WebSocket(`${CFG.BINANCE_WS}/${stream}`);
      this.ws.onmessage = e => {
        try{
          const msg = JSON.parse(e.data);
          if(msg.e === 'kline'){
            const k = msg.k;
            const candle = {
              time: Math.floor(k.t/1000),
              open: parseFloat(k.o),
              high: parseFloat(k.h),
              low: parseFloat(k.l),
              close: parseFloat(k.c),
              volume: parseFloat(k.v)
            };
            onCandle(candle, k.x);
          }
        }catch(err){console.warn(err)}
      };
      this.ws.onerror = () => this.scheduleReconnect();
      this.ws.onclose = () => this.scheduleReconnect();
    },

    unsubscribeKline(){
      if(this.ws){try{this.ws.close()}catch(e){}this.ws=null}
    },

    subscribeTickers(symbols, onUpdate){
      if(this.wsTicker){try{this.wsTicker.close()}catch(e){}}
      const streams = symbols.map(s=>`${s.toLowerCase()}@ticker`).join('/');
      this.wsTicker = new WebSocket(`${CFG.BINANCE_WS}/${streams.length<8000?streams:''}`);
      // For many symbols, use combined stream endpoint
      if(this.wsTicker.readyState === 0){
        // fallback: reconnect with combined stream
      }
      this.wsTicker.onopen = () => {
        // If we closed too early, reopen with combined
        if(this.wsTicker.url.indexOf('/stream')===-1 && symbols.length>1){
          this.wsTicker.close();
          this.wsTicker = new WebSocket(`${CFG.BINANCE_WS.replace('/ws','/stream')}?streams=${streams}`);
          this.wsTicker.onmessage = e => {
            try{
              const msg = JSON.parse(e.data);
              const d = msg.data || msg;
              if(d.e==='24hrTicker') onUpdate(d);
            }catch(err){}
          };
        }
      };
      this.wsTicker.onmessage = e => {
        try{
          const msg = JSON.parse(e.data);
          const d = msg.data || msg;
          if(d.e==='24hrTicker') onUpdate(d);
        }catch(err){}
      };
      this.wsTicker.onerror = () => {};
    },

    scheduleReconnect(){
      if(this.reconnectTimer) return;
      this.reconnectTimer = setTimeout(()=>{
        this.reconnectTimer = null;
        // Reconnect kline if we have a chart active
        if(state.symbol && state.timeframe){
          Chart.updateRealtime();
        }
      }, 3000);
    }
  };

  /* ============ CHART ENGINE ============ */
  const Chart = {
    instances: [],
    currentIdx: 0,

    getThemeColors(){
      const dark = state.theme==='dark';
      return {
        background: dark?'#0b0e14':'#ffffff',
        text: dark?'#a9b1bd':'#4a5468',
        grid: dark?'#1c222d':'#eef2f7',
        border: dark?'#2a3241':'#d9dfe8',
        crosshair: dark?'#6b7485':'#7a8599',
        upColor: '#26a69a',
        downColor: '#ef5350',
        wickUp: '#26a69a',
        wickDown: '#ef5350'
      };
    },

    buildLayout(){
      const layout = $('#chartLayout');
      layout.dataset.layout = state.layout;
      layout.innerHTML = '';
      this.instances = [];
      const count = state.layout==='1'?1:state.layout==='4'?4:2;
      for(let i=0;i<count;i++){
        const panel = document.createElement('div');
        panel.className = 'chart-panel';
        panel.innerHTML = `<div class="chart-container" id="chart${i}"></div><div class="volume-container" id="volume${i}"></div>`;
        layout.appendChild(panel);
      }
      // Init each chart
      for(let i=0;i<count;i++){
        this.createChart(i, i===0?state.symbol:(CFG.WATCHLIST[i]||state.symbol));
      }
      this.currentIdx = 0;
    },

    createChart(idx, symbol){
      const colors = this.getThemeColors();
      const chartEl = $(`#chart${idx}`);
      const volEl = $(`#volume${idx}`);
      if(!chartEl || !volEl) return;

      const chart = LightweightCharts.createChart(chartEl, {
        layout:{background:{type:'solid',color:colors.background},textColor:colors.text},
        grid:{vertLines:{color:colors.grid},horzLines:{color:colors.grid}},
        crosshair:{mode:1,vertLine:{color:colors.crosshair,labelBackgroundColor:colors.border},horzLine:{color:colors.crosshair,labelBackgroundColor:colors.border}},
        timeScale:{timeVisible:true,secondsVisible:false,borderColor:colors.border},
        rightPriceScale:{borderColor:colors.border},
        autoSize:true
      });

      const volChart = LightweightCharts.createChart(volEl, {
        layout:{background:{type:'solid',color:colors.background},textColor:colors.text},
        grid:{vertLines:{color:colors.grid},horzLines:{color:'transparent'}},
        timeScale:{visible:false,borderColor:colors.border},
        rightPriceScale:{borderColor:colors.border,scaleMargins:{top:0.1,bottom:0}},
        autoSize:true
      });

      // Sync time scales
      chart.timeScale().subscribeVisibleLogicalRangeChange(r=>{
        if(r) volChart.timeScale().setVisibleLogicalRange(r);
      });

      const inst = {
        idx, symbol, chart, volChart,
        candleSeries:null, lineSeries:null, areaSeries:null, barSeries:null, haSeries:null,
        volumeSeries:null,
        indicatorSeries:[], smcMarkers:[], drawingPrimitives:[],
        data:[], lastPrice:null
      };
      this.instances[idx] = inst;
      this.applyChartType(inst);

      // Crosshair move -> OHLC
      chart.subscribeCrosshairMove(param => {
        if(!param||!param.time){
          if(inst.data.length){
            const last = inst.data[inst.data.length-1];
            UI.updateOHLC(last);
          }
          return;
        }
        const d = param.seriesData.get(inst.candleSeries||inst.lineSeries||inst.areaSeries||inst.barSeries||inst.haSeries);
        if(d) UI.updateOHLC(d);
      });

      // Click for drawing tools
      chart.subscribeClick(param => {
        if(state.currentTool==='cursor') return;
        if(!param.time||!param.point) return;
        const price = param.seriesData.get(inst.candleSeries||inst.lineSeries);
        if(!price) return;
        Drawings.handleClick(inst, param.time, price.close||price.value||price);
      });

      return inst;
    },

    applyChartType(inst){
      const colors = this.getThemeColors();
      // Remove old main series
      [inst.candleSeries,inst.lineSeries,inst.areaSeries,inst.barSeries,inst.haSeries].forEach(s=>{
        if(s){try{inst.chart.removeSeries(s)}catch(e){}}
      });
      inst.candleSeries=inst.lineSeries=inst.areaSeries=inst.barSeries=inst.haSeries=null;

      const t = state.chartType;
      const common = {priceLineVisible:true,lastValueVisible:true};

      if(t==='candle'){
        inst.candleSeries = inst.chart.addCandlestickSeries({
          upColor:colors.upColor,downColor:colors.downColor,
          borderUpColor:colors.upColor,borderDownColor:colors.downColor,
          wickUpColor:colors.wickUp,wickDownColor:colors.wickDown,...common
        });
      } else if(t==='hollow'){
        inst.candleSeries = inst.chart.addCandlestickSeries({
          upColor:'transparent',downColor:'transparent',
          borderUpColor:colors.upColor,borderDownColor:colors.downColor,
          wickUpColor:colors.wickUp,wickDownColor:colors.wickDown,...common
        });
      } else if(t==='bar'){
        inst.barSeries = inst.chart.addBarSeries({
          upColor:colors.upColor,downColor:colors.downColor,...common
        });
      } else if(t==='line'){
        inst.lineSeries = inst.chart.addLineSeries({color:colors.upColor,lineWidth:2,...common});
      } else if(t==='area'){
        inst.areaSeries = inst.chart.addAreaSeries({
          lineColor:colors.upColor,topColor:'rgba(38,166,154,.3)',
          bottomColor:'rgba(38,166,154,.02)',lineWidth:2,...common
        });
      } else if(t==='baseline'){
        inst.lineSeries = inst.chart.addBaselineSeries({
          baseValue:{type:'price',price:0},
          topLineColor:colors.upColor,bottomLineColor:colors.downColor,
          topFillColor1:'rgba(38,166,154,.2)',bottomFillColor1:'rgba(239,83,80,.2)',
          ...common
        });
      } else if(t==='ha'){
        inst.haSeries = inst.chart.addCandlestickSeries({
          upColor:colors.upColor,downColor:colors.downColor,
          borderUpColor:colors.upColor,borderDownColor:colors.downColor,...common
        });
      }

      // Volume
      if(inst.volumeSeries){try{inst.volChart.removeSeries(inst.volumeSeries)}catch(e){}}
      inst.volumeSeries = inst.volChart.addHistogramSeries({
        priceFormat:{type:'volume'},
        priceScaleId:'right'
      });
    },

    async loadChart(idx=0){
      const inst = this.instances[idx];
      if(!inst) return;
      $('#loadingOverlay').classList.remove('hidden');
      try{
        const data = await Data.fetchKlines(inst.symbol, state.timeframe, 500);
        inst.data = data;
        this.setData(inst, data);
        Indicators.recompute(inst);
        SMC.recompute(inst);
        Drawings.redraw(inst);
        if(idx===0) UI.updateStatsFromData(data[data.length-1]);
      }catch(e){
        console.error(e);
        toast('Failed to load chart data','error');
      }finally{
        $('#loadingOverlay').classList.add('hidden');
      }
    },

    setData(inst, data){
      const t = state.chartType;
      let mainData = data;
      if(t==='ha'){
        mainData = Indicators.heikinAshi(data);
      }
      const series = inst.candleSeries||inst.lineSeries||inst.areaSeries||inst.barSeries||inst.haSeries;
      if(!series) return;

      if(t==='line' || t==='area' || t==='baseline'){
        series.setData(mainData.map(d=>({time:d.time,value:d.close})));
      } else {
        series.setData(mainData);
      }
      if(inst.volumeSeries){
        inst.volumeSeries.setData(data.map(d=>({
          time:d.time,
          value:d.volume,
          color:d.close>=d.open?'rgba(38,166,154,.5)':'rgba(239,83,80,.5)'
        })));
      }
    },

    updateRealtime(){
      this.instances.forEach((inst,i)=>{
        if(!inst) return;
        Data.subscribeKline(inst.symbol, state.timeframe,
          (candle, isClosed)=>{
            const series = inst.candleSeries||inst.lineSeries||inst.areaSeries||inst.barSeries||inst.haSeries;
            if(!series) return;
            inst.lastPrice = candle.close;
            if(state.chartType==='line'||state.chartType==='area'||state.chartType==='baseline'){
              series.update({time:candle.time,value:candle.close});
            } else if(state.chartType==='ha'){
              const ha = Indicators.heikinAshi([...inst.data.slice(0,-1), candle]);
              const last = ha[ha.length-1];
              series.update(last);
            } else {
              series.update(candle);
            }
            if(inst.volumeSeries){
              inst.volumeSeries.update({
                time:candle.time, value:candle.volume,
                color:candle.close>=candle.open?'rgba(38,166,154,.5)':'rgba(239,83,80,.5)'
              });
            }
            // Update last candle in data
            const lastIdx = inst.data.findIndex(d=>d.time===candle.time);
            if(lastIdx>=0) inst.data[lastIdx]=candle;
            else inst.data.push(candle);

            if(i===0){
              UI.updateStatsFromData(candle);
              Trading.updatePositionsPnL(candle.close, inst.symbol);
              Alerts.check(candle, inst.symbol);
            }
            if(isClosed){
              Indicators.recompute(inst);
              SMC.recompute(inst);
            }
          }
        );
      });
    },

    resize(){
      this.instances.forEach(inst=>{
        if(!inst) return;
        try{inst.chart.applyOptions({});inst.volChart.applyOptions({})}catch(e){}
      });
    },

    async changeSymbol(symbol, idx=0){
      const inst = this.instances[idx];
      if(!inst) return;
      inst.symbol = symbol;
      await this.loadChart(idx);
      if(idx===0){
        state.symbol = symbol;
        UI.updateSymbolDisplay();
        Watchlist.refresh();
      }
    },

    async changeTimeframe(tf){
      state.timeframe = tf;
      $$('.tf-btn').forEach(b=>b.classList.toggle('active', b.dataset.tf===tf));
      for(let i=0;i<this.instances.length;i++) await this.loadChart(i);
      this.updateRealtime();
      Storage.save();
    },

    changeChartType(t){
      state.chartType = t;
      $$('.ctype-btn').forEach(b=>b.classList.toggle('active', b.dataset.ctype===t));
      this.instances.forEach(inst=>{
        if(!inst) return;
        this.applyChartType(inst);
        this.setData(inst, inst.data);
        Indicators.recompute(inst);
      });
      Storage.save();
    },

    setLayout(layout){
      state.layout = layout;
      this.buildLayout();
      this.instances.forEach((inst,i)=>this.loadChart(i));
      this.updateRealtime();
      Storage.save();
    },

    screenshot(){
      const inst = this.instances[this.currentIdx];
      if(!inst) return;
      const url = inst.chart.takeScreenshot();
      const a = document.createElement('a');
      a.href = url;
      a.download = `kolati_${inst.symbol}_${state.timeframe}_${Date.now()}.png`;
      a.click();
      toast('Screenshot saved','success');
    }
  };

  /* ============ INDICATORS ============ */
  const Indicators = {
    LIB: [
      {id:'sma',name:'SMA',desc:'Simple Moving Average',params:[{name:'period',def:20}]},
      {id:'ema',name:'EMA',desc:'Exponential Moving Average',params:[{name:'period',def:20}]},
      {id:'wma',name:'WMA',desc:'Weighted Moving Average',params:[{name:'period',def:20}]},
      {id:'rsi',name:'RSI',desc:'Relative Strength Index',params:[{name:'period',def:14}]},
      {id:'macd',name:'MACD',desc:'MACD Line + Signal',params:[{name:'fast',def:12},{name:'slow',def:26},{name:'signal',def:9}]},
      {id:'bb',name:'Bollinger Bands',desc:'Volatility bands',params:[{name:'period',def:20},{name:'std',def:2}]},
      {id:'atr',name:'ATR',desc:'Average True Range',params:[{name:'period',def:14}]},
      {id:'stoch',name:'Stochastic',desc:'Stochastic Oscillator',params:[{name:'k',def:14},{name:'d',def:3}]},
      {id:'vwap',name:'VWAP',desc:'Volume Weighted Avg',params:[]},
      {id:'supertrend',name:'Supertrend',desc:'Trend indicator',params:[{name:'period',def:10},{name:'mult',def:3}]},
      {id:'obv',name:'OBV',desc:'On Balance Volume',params:[]},
      {id:'pivot',name:'Pivot Points',desc:'Classic pivots',params:[]}
    ],

    sma(data, period){
      const out=[];
      for(let i=period-1;i<data.length;i++){
        let s=0;for(let j=0;j<period;j++) s+=data[i-j].close;
        out.push({time:data[i].time,value:s/period});
      }
      return out;
    },
    ema(data, period){
      const out=[];const k=2/(period+1);
      let prev=data.slice(0,period).reduce((a,b)=>a+b.close,0)/period;
      out.push({time:data[period-1].time,value:prev});
      for(let i=period;i<data.length;i++){
        prev=data[i].close*k+prev*(1-k);
        out.push({time:data[i].time,value:prev});
      }
      return out;
    },
    wma(data, period){
      const out=[];const denom=period*(period+1)/2;
      for(let i=period-1;i<data.length;i++){
        let s=0;for(let j=0;j<period;j++) s+=data[i-j].close*(period-j);
        out.push({time:data[i].time,value:s/denom});
      }
      return out;
    },
    rsi(data, period){
      const out=[];let g=0,l=0;
      for(let i=1;i<=period;i++){
        const d=data[i].close-data[i-1].close;
        if(d>0)g+=d;else l-=d;
      }
      let ag=g/period,al=l/period;
      out.push({time:data[period].time,value:100-100/(1+ag/(al||1e-9))});
      for(let i=period+1;i<data.length;i++){
        const d=data[i].close-data[i-1].close;
        const g=d>0?d:0, l=d<0?-d:0;
        ag=(ag*(period-1)+g)/period;
        al=(al*(period-1)+l)/period;
        out.push({time:data[i].time,value:100-100/(1+ag/(al||1e-9))});
      }
      return out;
    },
    macd(data, fast, slow, signal){
      const ef=this.ema(data,fast), es=this.ema(data,slow);
      const offset=slow-fast;
      const ml=[];
      for(let i=0;i<ef.length;i++){
        const e=es[i-offset];
        if(e) ml.push({time:ef[i].time,value:ef[i].value-e.value});
      }
      const k=2/(signal+1);
      let prev=ml.slice(0,signal).reduce((a,b)=>a+b.value,0)/signal;
      const sig=[{time:ml[signal-1].time,value:prev}];
      const hist=[{time:ml[signal-1].time,value:ml[signal-1].value-prev,color:ml[signal-1].value-prev>=0?'rgba(38,166,154,.6)':'rgba(239,83,80,.6)'}];
      for(let i=signal;i<ml.length;i++){
        prev=ml[i].value*k+prev*(1-k);
        sig.push({time:ml[i].time,value:prev});
        const h=ml[i].value-prev;
        hist.push({time:ml[i].time,value:h,color:h>=0?'rgba(38,166,154,.6)':'rgba(239,83,80,.6)'});
      }
      return {macd:ml,signal:sig,hist};
    },
    bb(data, period, mult){
      const sma=this.sma(data,period);
      const upper=[],lower=[];
      for(let i=period-1;i<data.length;i++){
        let s=0;for(let j=0;j<period;j++) s+=Math.pow(data[i-j].close-sma[i-period+1].value,2);
        const std=Math.sqrt(s/period);
        upper.push({time:data[i].time,value:sma[i-period+1].value+mult*std});
        lower.push({time:data[i].time,value:sma[i-period+1].value-mult*std});
      }
      return {mid:sma,upper,lower};
    },
    atr(data, period){
      const trs=[];
      for(let i=1;i<data.length;i++){
        const tr=Math.max(
          data[i].high-data[i].low,
          Math.abs(data[i].high-data[i-1].close),
          Math.abs(data[i].low-data[i-1].close)
        );
        trs.push({time:data[i].time,value:tr});
      }
      return this.ema(trs.map((t,i)=>({time:t.time,close:t.value})),period).map((v,i)=>({time:trs[i].time,value:v.value}));
    },
    stoch(data, k, d){
      const out=[];
      for(let i=k-1;i<data.length;i++){
        let hh=-Infinity,ll=Infinity;
        for(let j=0;j<k;j++){hh=Math.max(hh,data[i-j].high);ll=Math.min(ll,data[i-j].low);}
        const kv=100*(data[i].close-ll)/(hh-ll||1e-9);
        out.push({time:data[i].time,value:kv});
      }
      return out;
    },
    vwap(data){
      let cumPV=0,cumV=0;const out=[];
      for(const d of data){
        const tp=(d.high+d.low+d.close)/3;
        cumPV+=tp*d.volume;cumV+=d.volume;
        out.push({time:d.time,value:cumPV/(cumV||1e-9)});
      }
      return out;
    },
    supertrend(data, period, mult){
      const atr=this.atr(data,period);
      const out=[];let trend=1,prevST=0;
      for(let i=period;i<data.length;i++){
        const a=atr[i-period]?.value||0;
        const mid=(data[i].high+data[i].low)/2;
        let up=mid-mult*a, dn=mid+mult*a;
        const st=trend===1?up:dn;
        if(data[i].close>prevST) trend=1;
        else if(data[i].close<prevST) trend=-1;
        out.push({time:data[i].time,value:st,color:trend===1?'#26a69a':'#ef5350'});
        prevST=st;
      }
      return out;
    },
    obv(data){
      const out=[{time:data[0].time,value:0}];
      let prev=data[0].close, acc=0;
      for(let i=1;i<data.length;i++){
        if(data[i].close>prev) acc+=data[i].volume;
        else if(data[i].close<prev) acc-=data[i].volume;
        out.push({time:data[i].time,value:acc});
        prev=data[i].close;
      }
      return out;
    },
    pivot(data){
      const last=data[data.length-1], prev=data[data.length-2]||last;
      const p=(prev.high+prev.low+prev.close)/3;
      return {
        r2:2*p-prev.low, r1:2*p-prev.high, p,
        s1:2*p-prev.high, s2:2*p-prev.low
      };
    },
    heikinAshi(data){
      const out=[];
      let ho=(data[0].open+data[0].close)/2, hc=ho, hh=ho, hl=ho;
      for(let i=0;i<data.length;i++){
        const d=data[i];
        const nc=(d.open+d.high+d.low+d.close)/4;
        const no=i===0?ho:(ho+hc)/2;
        const nh=Math.max(d.high,ho,hc);
        const nl=Math.min(d.low,ho,hc);
        out.push({time:d.time,open:no,close:nc,high:nh,low:nl,volume:d.volume});
        ho=no;hc=nc;hh=nh;hl=nl;
      }
      return out;
    },

    compute(id, data, params={}){
      switch(id){
        case 'sma': return [this.sma(data, params.period||20)];
        case 'ema': return [this.ema(data, params.period||20)];
        case 'wma': return [this.wma(data, params.period||20)];
        case 'rsi': return [this.rsi(data, params.period||14)];
        case 'macd': {const m=this.macd(data,params.fast||12,params.slow||26,params.signal||9);return [m.macd,m.signal,m.hist];}
        case 'bb': {const b=this.bb(data,params.period||20,params.std||2);return [b.upper,b.mid,b.lower];}
        case 'atr': return [this.atr(data, params.period||14)];
        case 'stoch': return [this.stoch(data, params.k||14, params.d||3)];
        case 'vwap': return [this.vwap(data)];
        case 'supertrend': return [this.supertrend(data, params.period||10, params.mult||3)];
        case 'obv': return [this.obv(data)];
        default: return [];
      }
    },

    addIndicator(id, params={}){
      const exists = state.indicators.find(i=>i.id===id);
      if(exists){exists.params=params;}
      else state.indicators.push({id,params});
      this.recomputeAll();
      UI.renderIndicatorModal();
      Storage.save();
    },
    removeIndicator(id){
      state.indicators = state.indicators.filter(i=>i.id!==id);
      this.recomputeAll();
      UI.renderIndicatorModal();
      Storage.save();
    },

    recompute(inst){
      // Remove old indicator series
      inst.indicatorSeries.forEach(s=>{try{inst.chart.removeSeries(s)}catch(e){}});
      inst.indicatorSeries=[];
      const colors=['#f59e0b','#8b5cf6','#ec4899','#06b6d4','#84cc16'];
      state.indicators.forEach((ind,ii)=>{
        const seriesArr = this.compute(ind.id, inst.data, ind.params);
        seriesArr.forEach((s,i)=>{
          if(!s||!s.length) return;
          // Histogram
          if(s[0].color!==undefined && s[0].value!==undefined){
            const ser = inst.chart.addHistogramSeries({priceLineVisible:false,lastValueVisible:false});
            ser.setData(s);
            inst.indicatorSeries.push(ser);
          } else {
            const ser = inst.chart.addLineSeries({
              color:colors[(ii+i)%colors.length],
              lineWidth:1.5,
              priceLineVisible:false,
              lastValueVisible:false
            });
            ser.setData(s);
            inst.indicatorSeries.push(ser);
          }
        });
      });
      // Pivots
      if(state.indicators.find(i=>i.id==='pivot')){
        const p = this.pivot(inst.data);
        [p.r2,p.r1,p.p,p.s1,p.s2].forEach((v,i)=>{
          const line = inst.chart.createPriceLine({
            price:v, color:colors[i%colors.length],
            lineWidth:1, lineStyle:2, axisLabelVisible:true,
            title:['R2','R1','P','S1','S2'][i]
          });
          inst.indicatorSeries.push(line);
        });
      }
    },
    recomputeAll(){Chart.instances.forEach(i=>i&&this.recompute(i))}
  };

  /* ============ SMC ENGINE ============ */
  const SMC = {
    swings: [],
    recompute(inst){
      // Remove old
      inst.smcMarkers.forEach(m=>{try{inst.chart.removeSeries(m)}catch(e){}});
      inst.smcMarkers=[];
      if(!state.smc.structure && !state.smc.bos && !state.smc.choch && !state.smc.ob && !state.smc.fvg && !state.smc.liquidity) return;

      const data = inst.data;
      if(data.length<10) return;

      // Swing detection
      const swings = this.findSwings(data, 5);
      this.swings = swings;

      if(state.smc.structure){
        const markers = swings.map(s=>({
          time:s.time,
          position:s.type==='high'?'aboveBar':'belowBar',
          color:s.type==='high'?'#ef5350':'#26a69a',
          shape:s.type==='high'?'arrowDown':'arrowUp',
          text:s.type==='high'?'SH':'SL',
          size:0.8
        }));
        if(markers.length){
          // Use a dummy series for markers
          const ms = inst.chart.addLineSeries({priceLineVisible:false,lastValueVisible:false,color:'transparent'});
          ms.setData(data.map(d=>({time:d.time,value:d.close})));
          ms.setMarkers(markers);
          inst.smcMarkers.push(ms);
        }
      }

      // BOS / CHoCH
      if(state.smc.bos || state.smc.choch){
        const structLines = this.detectStructure(swings, data);
        structLines.forEach(sl=>{
          const line = inst.chart.createPriceLine({
            price:sl.price, color:sl.type==='bos'?'#3b82f6':'#f59e0b',
            lineWidth:1, lineStyle:sl.type==='bos'?0:2,
            axisLabelVisible:true, title:sl.type.toUpperCase()
          });
          inst.smcMarkers.push(line);
        });
      }

      // Order Blocks
      if(state.smc.ob){
        const obs = this.findOrderBlocks(data, swings);
        obs.forEach(ob=>{
          // Represent as price lines for top/bottom
          const top = inst.chart.createPriceLine({price:ob.high,color:'rgba(59,130,246,.5)',lineWidth:1,lineStyle:2,axisLabelVisible:false,title:''});
          const bot = inst.chart.createPriceLine({price:ob.low,color:'rgba(59,130,246,.5)',lineWidth:1,lineStyle:2,axisLabelVisible:false,title:'OB'});
          inst.smcMarkers.push(top,bot);
        });
      }

      // Fair Value Gaps
      if(state.smc.fvg){
        const fvgs = this.findFVGs(data);
        fvgs.forEach(f=>{
          const line = inst.chart.createPriceLine({
            price:(f.high+f.low)/2, color:'rgba(245,158,11,.6)',
            lineWidth:1, lineStyle:2, axisLabelVisible:false, title:'FVG'
          });
          inst.smcMarkers.push(line);
        });
      }
    },

    findSwings(data, lookback){
      const swings=[];
      for(let i=lookback;i<data.length-lookback;i++){
        let isHigh=true,isLow=true;
        for(let j=1;j<=lookback;j++){
          if(data[i].high<=data[i-j].high||data[i].high<=data[i+j].high) isHigh=false;
          if(data[i].low>=data[i-j].low||data[i].low>=data[i+j].low) isLow=false;
        }
        if(isHigh) swings.push({type:'high',time:data[i].time,price:data[i].high,idx:i});
        if(isLow) swings.push({type:'low',time:data[i].time,price:data[i].low,idx:i});
      }
      return swings.sort((a,b)=>a.idx-b.idx);
    },

    detectStructure(swings, data){
      const lines=[];
      let lastHigh=null,lastLow=null,trend=0; // 1 up, -1 down
      for(const s of swings){
        if(s.type==='high'){
          if(lastHigh && s.price>lastHigh.price && trend!==-1){
            lines.push({type:'bos',price:lastHigh.price});
            trend=1;
          } else if(lastHigh && s.price>lastHigh.price && trend===-1){
            lines.push({type:'choch',price:lastHigh.price});
            trend=1;
          }
          lastHigh=s;
        } else {
          if(lastLow && s.price<lastLow.price && trend!==1){
            lines.push({type:'bos',price:lastLow.price});
            trend=-1;
          } else if(lastLow && s.price<lastLow.price && trend===1){
            lines.push({type:'choch',price:lastLow.price});
            trend=-1;
          }
          lastLow=s;
        }
      }
      return lines;
    },

    findOrderBlocks(data, swings){
      const obs=[];
      for(let i=1;i<data.length-1;i++){
        const prev=data[i-1], cur=data[i], next=data[i+1];
        // Bullish OB: down candle followed by strong up move
        if(prev.close<prev.open && cur.close>cur.open && cur.close>prev.open){
          obs.push({type:'bull',low:prev.low,high:prev.open,time:prev.time});
        }
        // Bearish OB
        if(prev.close>prev.open && cur.close<cur.open && cur.close<prev.open){
          obs.push({type:'bear',low:prev.close,high:prev.high,time:prev.time});
        }
      }
      return obs.slice(-8);
    },

    findFVGs(data){
      const fvgs=[];
      for(let i=2;i<data.length;i++){
        const a=data[i-2], b=data[i-1], c=data[i];
        // Bullish FVG: gap up
        if(a.high<c.low){
          fvgs.push({type:'bull',low:a.high,high:c.low,time:b.time});
        }
        // Bearish FVG
        if(a.low>c.high){
          fvgs.push({type:'bear',low:c.high,high:a.low,time:b.time});
        }
      }
      return fvgs.slice(-10);
    },

    toggle(key){
      state.smc[key] = !state.smc[key];
      Chart.instances.forEach(i=>i&&this.recompute(i));
      Storage.save();
    }
  };

  /* ============ DRAWINGS ============ */
  const Drawings = {
    pending: null, // {tool, firstPoint}
    redraw(inst){
      inst.drawingPrimitives.forEach(p=>{try{
        if(p.line) inst.chart.removeSeries(p.line);
        if(p.series) inst.chart.removeSeries(p.series);
      }catch(e){}});
      inst.drawingPrimitives=[];
      const myDrawings = state.drawings.filter(d=>d.symbol===inst.symbol && d.tf===state.timeframe);
      myDrawings.forEach(d=>this.renderOne(inst,d));
    },
    renderOne(inst, d){
      if(state.drawingLocked) return;
      try{
        if(d.type==='hline'){
          const line = inst.chart.createPriceLine({price:d.price,color:d.color||'#3b82f6',lineWidth:d.width||1,lineStyle:0,axisLabelVisible:true,title:d.label||''});
          inst.drawingPrimitives.push({line});
        } else if(d.type==='trendline' || d.type==='ray' || d.type==='channel'){
          const s = inst.chart.addLineSeries({color:d.color||'#3b82f6',lineWidth:d.width||1,priceLineVisible:false,lastValueVisible:false});
          s.setData(d.points);
          inst.drawingPrimitives.push({series:s});
        } else if(d.type==='rect'){
          // Approximate with two price lines
          const t = inst.chart.createPriceLine({price:d.high,color:d.color||'#3b82f6',lineWidth:1,lineStyle:2,axisLabelVisible:false,title:''});
          const b = inst.chart.createPriceLine({price:d.low,color:d.color||'#3b82f6',lineWidth:1,lineStyle:2,axisLabelVisible:false,title:'RECT'});
          inst.drawingPrimitives.push({line:t},{line:b});
        } else if(d.type==='fib'){
          const levels=[0,0.236,0.382,0.5,0.618,0.786,1];
          levels.forEach(l=>{
            const price=d.low+(d.high-d.low)*l;
            const line=inst.chart.createPriceLine({price,color:'#f59e0b',lineWidth:1,lineStyle:l===0||l===1?0:2,axisLabelVisible:true,title:l.toFixed(3)});
            inst.drawingPrimitives.push({line});
          });
        } else if(d.type==='long' || d.type==='short'){
          const line=inst.chart.createPriceLine({price:d.price,color:d.type==='long'?'#26a69a':'#ef5350',lineWidth:2,lineStyle:0,axisLabelVisible:true,title:d.type.toUpperCase()});
          inst.drawingPrimitives.push({line});
        } else if(d.type==='text'){
          // Lightweight Charts doesn't natively support text; use marker
          const ms = inst.chart.addLineSeries({priceLineVisible:false,lastValueVisible:false,color:'transparent'});
          ms.setData([{time:d.time,value:d.price}]);
          ms.setMarkers([{time:d.time,position:'belowBar',color:'#3b82f6',shape:'circle',text:d.text}]);
          inst.drawingPrimitives.push({series:ms});
        }
      }catch(e){console.warn('Drawing render failed',e)}
    },
    handleClick(inst, time, price){
      const tool = state.currentTool;
      if(tool==='cursor' || tool==='crosshair') return;
      if(!this.pending){
        this.pending = {tool, firstPoint:{time, price: typeof price==='object'?price.close:price}};
        toast(`Click second point for ${tool}`,'info',1500);
        return;
      }
      const p1 = this.pending.firstPoint;
      const p2 = {time, price: typeof price==='object'?price.close:price};
      const drawing = this.buildDrawing(tool, p1, p2);
      if(drawing){
        state.drawings.push(drawing);
        this.undoStack = state.drawings.slice();
        this.redoStack = [];
        this.redraw(inst);
        Storage.save();
      }
      this.pending=null;
      state.currentTool='cursor';
      $$('.tool-btn').forEach(b=>b.classList.toggle('active', b.dataset.tool==='cursor'));
    },
    buildDrawing(tool, p1, p2){
      const base = {id:Date.now(), symbol:state.symbol, tf:state.timeframe, color:'#3b82f6', width:1};
      switch(tool){
        case 'hline': return {...base, type:'hline', price:p1.price};
        case 'vline': return {...base, type:'vline', time:p1.time};
        case 'trendline': return {...base, type:'trendline', points:[{time:p1.time,value:p1.price},{time:p2.time,value:p2.price}]};
        case 'ray': return {...base, type:'ray', points:[{time:p1.time,value:p1.price},{time:p2.time,value:p2.price}]};
        case 'channel': return {...base, type:'channel', points:[{time:p1.time,value:p1.price},{time:p2.time,value:p2.price}]};
        case 'rect': return {...base, type:'rect', low:Math.min(p1.price,p2.price), high:Math.max(p1.price,p2.price)};
        case 'fib': return {...base, type:'fib', low:Math.min(p1.price,p2.price), high:Math.max(p1.price,p2.price)};
        case 'long': return {...base, type:'long', price:p1.price};
        case 'short': return {...base, type:'short', price:p1.price};
        case 'text': {
          const text = prompt('Enter text:');
          if(!text) return null;
          return {...base, type:'text', time:p1.time, price:p1.price, text};
        }
        default: return {...base, type:'hline', price:p1.price};
      }
    },
    clear(){
      state.drawings = state.drawings.filter(d=>!(d.symbol===state.symbol && d.tf===state.timeframe));
      Chart.instances.forEach(i=>i&&this.redraw(i));
      Storage.save();
    },
    undo(){
      if(!state.drawings.length) return;
      const last = state.drawings.pop();
      this.redoStack.push(last);
      Chart.instances.forEach(i=>i&&this.redraw(i));
      Storage.save();
    },
    redo(){
      if(!this.redoStack.length) return;
      const d = this.redoStack.pop();
      state.drawings.push(d);
      Chart.instances.forEach(i=>i&&this.redraw(i));
      Storage.save();
    }
  };

  /* ============ WATCHLIST ============ */
  const Watchlist = {
    async init(){
      try{
        const tickers = await Data.fetchAllTickers();
        state.tickerData = tickers;
        this.render();
        Data.subscribeTickers(state.watchlist, t=>{
          state.tickerData[t.s] = t;
          this.updateRow(t.s);
          if(t.s===state.symbol) UI.updateStatsFromTicker(t);
        });
      }catch(e){
        console.warn('Watchlist init failed',e);
        toast('Watchlist data unavailable','warn');
      }
    },
    render(){
      const body = $('#watchlistBody');
      const search = $('#wlSearch').value.toUpperCase();
      const sort = $('#wlSort').value;
      let items = state.watchlist.filter(s=>s.includes(search));
      if(sort==='change') items.sort((a,b)=>(parseFloat(state.tickerData[b]?.priceChangePercent)||0)-(parseFloat(state.tickerData[a]?.priceChangePercent)||0));
      else if(sort==='volume') items.sort((a,b)=>(parseFloat(state.tickerData[b]?.quoteVolume)||0)-(parseFloat(state.tickerData[a]?.quoteVolume)||0));
      else if(sort==='price') items.sort((a,b)=>(parseFloat(state.tickerData[b]?.lastPrice)||0)-(parseFloat(state.tickerData[a]?.lastPrice)||0));

      body.innerHTML = items.map(s=>{
        const t = state.tickerData[s]||{};
        const chg = parseFloat(t.priceChangePercent||0);
        const cls = chg>=0?'up':'down';
        return `<div class="wl-item ${s===state.symbol?'active':''}" data-sym="${s}">
          <div><div class="sym">${s}</div></div>
          <div class="price">${fmtPrice(t.lastPrice)}</div>
          <div class="chg ${cls}">${chg>=0?'+':''}${chg.toFixed(2)}%</div>
        </div>`;
      }).join('');
      body.querySelectorAll('.wl-item').forEach(el=>{
        el.onclick = ()=>{
          Chart.changeSymbol(el.dataset.sym, 0);
          $$('.wl-item').forEach(e=>e.classList.remove('active'));
          el.classList.add('active');
        };
      });
    },
    updateRow(sym){
      const el = $(`.wl-item[data-sym="${sym}"]`);
      if(!el) return;
      const t = state.tickerData[sym]||{};
      const chg = parseFloat(t.priceChangePercent||0);
      el.querySelector('.price').textContent = fmtPrice(t.lastPrice);
      const chgEl = el.querySelector('.chg');
      chgEl.textContent = `${chg>=0?'+':''}${chg.toFixed(2)}%`;
      chgEl.className = 'chg ' + (chg>=0?'up':'down');
    },
    refresh(){this.render()}
  };

  /* ============ TRADING (Paper) ============ */
  const Trading = {
    side:'buy', otype:'market',
    init(){
      this.bind();
      this.render();
    },
    bind(){
      $$('.tr-tab').forEach(b=>b.onclick=()=>{
        $$('.tr-tab').forEach(x=>x.classList.remove('active'));
        b.classList.add('active');
        this.side = b.dataset.side;
        const btn = $('#submitOrder');
        btn.className = 'submit-order ' + (this.side==='buy'?'buy':'sell');
        btn.textContent = `PLACE ${this.side.toUpperCase()} ORDER`;
      });
      $$('.ot-btn').forEach(b=>b.onclick=()=>{
        $$('.ot-btn').forEach(x=>x.classList.remove('active'));
        b.classList.add('active');
        this.otype = b.dataset.otype;
        $('#trPrice').disabled = this.otype==='market';
        if(this.otype==='market') $('#trPrice').value='';
      });
      $$('.pct-row button').forEach(b=>b.onclick=()=>{
        const pct = parseFloat(b.dataset.pct)/100;
        const price = this.getPrice();
        if(!price) return;
        const amt = (state.balance*pct)/price;
        $('#trAmount').value = amt.toFixed(6);
        this.updateRR();
      });
      ['trPrice','trAmount','trSL','trTP'].forEach(id=>{
        $('#'+id).oninput = ()=>this.updateRR();
      });
      $('#submitOrder').onclick = ()=>this.submit();
    },
    getPrice(){
      const inst = Chart.instances[0];
      if(!inst) return null;
      const p = parseFloat($('#trPrice').value);
      if(!isNaN(p) && p>0) return p;
      return inst.lastPrice || (inst.data[inst.data.length-1]?.close);
    },
    updateRR(){
      const entry = parseFloat($('#trPrice').value) || this.getPrice();
      const sl = parseFloat($('#trSL').value);
      const tp = parseFloat($('#trTP').value);
      if(!entry || !sl || !tp){$('#rrRatio').textContent='—';return}
      const risk = Math.abs(entry-sl);
      const reward = Math.abs(tp-entry);
      if(risk===0){$('#rrRatio').textContent='—';return}
      $('#rrRatio').textContent = '1:'+(reward/risk).toFixed(2);
    },
    submit(){
      const price = this.getPrice();
      const amount = parseFloat($('#trAmount').value);
      if(!price || !amount || amount<=0){toast('Invalid price or amount','error');return}
      const cost = price*amount;
      if(cost>state.balance){toast('Insufficient balance','error');return}
      const sl = parseFloat($('#trSL').value)||null;
      const tp = parseFloat($('#trTP').value)||null;

      if(this.otype==='market'){
        state.balance -= cost;
        state.positions.push({
          id:Date.now(), symbol:state.symbol, side:this.side, size:amount,
          entry:price, sl, tp, openTime:Date.now()
        });
        toast(`${this.side.toUpperCase()} ${amount} ${state.symbol} @ ${fmtPrice(price)}`,'success');
      } else {
        state.orders.push({
          id:Date.now(), symbol:state.symbol, type:this.otype, side:this.side,
          size:amount, price, sl, tp, time:Date.now()
        });
        toast(`${this.otype} ${this.side} order placed`,'success');
      }
      this.render();
      Storage.save();
    },
    updatePositionsPnL(currentPrice, symbol){
      state.positions.forEach(p=>{
        if(p.symbol!==symbol) return;
        const diff = p.side==='buy'?currentPrice-p.entry:p.entry-currentPrice;
        p.pnl = diff*p.size;
        p.mark = currentPrice;
        // Check SL/TP
        if(p.sl){
          if(p.side==='buy' && currentPrice<=p.sl) this.closePosition(p.id, p.sl, 'SL');
          else if(p.side==='sell' && currentPrice>=p.sl) this.closePosition(p.id, p.sl, 'SL');
        }
        if(p.tp){
          if(p.side==='buy' && currentPrice>=p.tp) this.closePosition(p.id, p.tp, 'TP');
          else if(p.side==='sell' && currentPrice<=p.tp) this.closePosition(p.id, p.tp, 'TP');
        }
      });
      // Check orders
      state.orders.forEach(o=>{
        if(o.symbol!==symbol) return;
        if(o.type==='limit'){
          if(o.side==='buy' && currentPrice<=o.price) this.fillOrder(o, currentPrice);
          else if(o.side==='sell' && currentPrice>=o.price) this.fillOrder(o, currentPrice);
        } else if(o.type==='stop'){
          if(o.side==='buy' && currentPrice>=o.price) this.fillOrder(o, currentPrice);
          else if(o.side==='sell' && currentPrice<=o.price) this.fillOrder(o, currentPrice);
        }
      });
      this.render();
    },
    fillOrder(o, price){
      state.orders = state.orders.filter(x=>x.id!==o.id);
      const cost = price*o.size;
      if(cost>state.balance){toast('Order cancelled: insufficient balance','warn');return}
      state.balance -= cost;
      state.positions.push({
        id:Date.now(), symbol:o.symbol, side:o.side, size:o.size,
        entry:price, sl:o.sl, tp:o.tp, openTime:Date.now()
      });
      toast(`Order filled @ ${fmtPrice(price)}`,'success');
    },
    closePosition(id, price, reason){
      const p = state.positions.find(x=>x.id===id);
      if(!p) return;
      const diff = p.side==='buy'?price-p.entry:p.entry-price;
      const pnl = diff*p.size;
      state.balance += price*p.size;
      state.history.push({
        id:Date.now(), time:Date.now(), symbol:p.symbol, side:p.side,
        size:p.size, entry:p.entry, exit:price, pnl, reason
      });
      state.positions = state.positions.filter(x=>x.id!==id);
      toast(`Position closed (${reason}): PnL $${pnl.toFixed(2)}`, pnl>=0?'success':'warn');
    },
    render(){
      // Positions
      const pb = $('#positionsBody');
      pb.innerHTML = state.positions.map(p=>`
        <tr>
          <td>${p.symbol}</td>
          <td class="${p.side==='buy'?'bull':'bear'}">${p.side.toUpperCase()}</td>
          <td>${p.size.toFixed(6)}</td>
          <td>${fmtPrice(p.entry)}</td>
          <td>${fmtPrice(p.mark||p.entry)}</td>
          <td class="${(p.pnl||0)>=0?'bull':'bear'}">$${(p.pnl||0).toFixed(2)}</td>
          <td>${p.sl?fmtPrice(p.sl):'—'}</td>
          <td>${p.tp?fmtPrice(p.tp):'—'}</td>
          <td><button data-close="${p.id}">Close</button></td>
        </tr>`).join('') || '<tr><td colspan="9" style="text-align:center;color:var(--text-2)">No open positions</td></tr>';
      pb.querySelectorAll('[data-close]').forEach(b=>b.onclick=()=>{
        const id = parseInt(b.dataset.close);
        const p = state.positions.find(x=>x.id===id);
        if(p) this.closePosition(id, p.mark||p.entry, 'Manual');
        this.render();
        Storage.save();
      });

      // Orders
      const ob = $('#ordersBody');
      ob.innerHTML = state.orders.map(o=>`
        <tr>
          <td>${o.symbol}</td><td>${o.type.toUpperCase()}</td>
          <td class="${o.side==='buy'?'bull':'bear'}">${o.side.toUpperCase()}</td>
          <td>${o.size.toFixed(6)}</td><td>${fmtPrice(o.price)}</td>
          <td>${o.sl?fmtPrice(o.sl):'—'}</td><td>${o.tp?fmtPrice(o.tp):'—'}</td>
          <td><button data-cancel="${o.id}">Cancel</button></td>
        </tr>`).join('') || '<tr><td colspan="8" style="text-align:center;color:var(--text-2)">No open orders</td></tr>';
      ob.querySelectorAll('[data-cancel]').forEach(b=>b.onclick=()=>{
        state.orders = state.orders.filter(x=>x.id!==parseInt(b.dataset.cancel));
        this.render();Storage.save();
      });

      // History
      const hb = $('#historyBody');
      hb.innerHTML = state.history.slice().reverse().map(h=>`
        <tr>
          <td>${new Date(h.time).toLocaleString()}</td>
          <td>${h.symbol}</td>
          <td class="${h.side==='buy'?'bull':'bear'}">${h.side.toUpperCase()}</td>
          <td>${h.size.toFixed(6)}</td>
          <td>${fmtPrice(h.entry)}</td>
          <td>${fmtPrice(h.exit)}</td>
          <td class="${h.pnl>=0?'bull':'bear'}">$${h.pnl.toFixed(2)}</td>
        </tr>`).join('') || '<tr><td colspan="7" style="text-align:center;color:var(--text-2)">No trade history</td></tr>';

      // Account
      const upnl = state.positions.reduce((a,p)=>a+(p.pnl||0),0);
      const rpnl = state.history.reduce((a,h)=>a+h.pnl,0);
      const equity = state.balance + state.positions.reduce((a,p)=>(p.mark||p.entry)*p.size,0);
      $('#acctEquity').textContent = '$'+fmt(equity);
      $('#acctAvail').textContent = '$'+fmt(state.balance);
      $('#acctUPnL').textContent = '$'+fmt(upnl);
      $('#acctUPnL').className = 'acct-val ' + (upnl>=0?'up':'down');
      $('#acctRPnL').textContent = '$'+fmt(rpnl);
      $('#acctRPnL').className = 'acct-val ' + (rpnl>=0?'up':'down');
      $('#balanceDisplay').textContent = '$'+fmt(state.balance);
      const wins = state.history.filter(h=>h.pnl>0).length;
      $('#acctWR').textContent = state.history.length?((wins/state.history.length)*100).toFixed(1)+'%':'—';
      $('#acctTrades').textContent = state.history.length;

      $('#posCount').textContent = state.positions.length;
      $('#ordCount').textContent = state.orders.length;
    }
  };

  /* ============ ALERTS ============ */
  const Alerts = {
    init(){
      $('#newAlertBtn').onclick = ()=>$('#alertModal').classList.remove('hidden');
      $('#createAlertBtn').onclick = ()=>this.create();
      this.render();
      if('Notification' in window && Notification.permission==='default'){
        Notification.requestPermission();
      }
    },
    create(){
      const cond = $('#alertCondition').value;
      const price = parseFloat($('#alertPrice').value);
      const msg = $('#alertMsg').value || `${state.symbol} ${cond} ${price}`;
      if(!price){toast('Enter a valid price','error');return}
      state.alerts.push({
        id:Date.now(), symbol:state.symbol, condition:cond, price,
        message:msg, triggered:false, time:Date.now()
      });
      $('#alertModal').classList.add('hidden');
      $('#alertPrice').value='';$('#alertMsg').value='';
      this.render();
      Storage.save();
      toast('Alert created','success');
    },
    check(candle, symbol){
      state.alerts.forEach(a=>{
        if(a.triggered || a.symbol!==symbol) return;
        let hit=false;
        if(a.condition==='cross_up' && candle.close>a.price) hit=true;
        if(a.condition==='cross_down' && candle.close<a.price) hit=true;
        if(a.condition==='above' && candle.close>a.price) hit=true;
        if(a.condition==='below' && candle.close<a.price) hit=true;
        if(hit){
          a.triggered=true;
          toast(`🔔 ${a.message}`,'warn',8000);
          if('Notification' in window && Notification.permission==='granted'){
            new Notification('KOLATI Alert',{body:a.message});
          }
          try{const beep=new AudioContext();const o=beep.createOscillator();o.connect(beep.destination);o.start();setTimeout(()=>o.stop(),200)}catch(e){}
        }
      });
      this.render();
    },
    render(){
      const b = $('#alertsBody');
      b.innerHTML = state.alerts.map(a=>`
        <tr>
          <td>${a.condition.replace('_',' ')}</td>
          <td>${a.symbol}</td>
          <td>${fmtPrice(a.price)}</td>
          <td>${a.triggered?'<span class="up">Triggered</span>':'<span style="color:var(--warn)">Active</span>'}</td>
          <td><button data-del="${a.id}">Delete</button></td>
        </tr>`).join('') || '<tr><td colspan="5" style="text-align:center;color:var(--text-2)">No alerts</td></tr>';
      b.querySelectorAll('[data-del]').forEach(btn=>btn.onclick=()=>{
        state.alerts = state.alerts.filter(x=>x.id!==parseInt(btn.dataset.del));
        this.render();Storage.save();
      });
      $('#alertCount').textContent = state.alerts.filter(a=>!a.triggered).length;
    }
  };

  /* ============ MARKET / NEWS ============ */
  const Market = {
    async init(){
      try{
        const r = await fetch('https://api.coingecko.com/api/v3/global');
        const d = await r.json();
        const data = d.data;
        $('#btcDom').textContent = data.market_cap_percentage.btc.toFixed(1)+'%';
        $('#totalMcap').textContent = '$'+fmtVol(data.total_market_cap.usd);
        $('#totalVol').textContent = '$'+fmtVol(data.total_volume.usd);
        $('#activeCoins').textContent = data.active_cryptocurrencies.toLocaleString();
      }catch(e){
        $('#btcDom').textContent='—';$('#totalMcap').textContent='—';
      }
      try{
        const r = await fetch('https://api.coingecko.com/api/v3/search/trending');
        const d = await r.json();
        $('#trendingList').innerHTML = d.coins.slice(0,8).map(c=>{
          const item=c.item;
          return `<div class="mini-item" data-sym="${item.symbol.toUpperCase()}USDT">
            <span>${item.symbol.toUpperCase()}</span>
            <span class="chg up">#${item.market_cap_rank||'—'}</span>
          </div>`;
        }).join('');
        $('#trendingList').querySelectorAll('.mini-item').forEach(el=>el.onclick=()=>Chart.changeSymbol(el.dataset.sym,0));
      }catch(e){}
      // Gainers/losers from tickers
      setTimeout(()=>{
        const arr = Object.values(state.tickerData).filter(t=>t.symbol.endsWith('USDT'));
        const sorted = arr.sort((a,b)=>parseFloat(b.priceChangePercent)-parseFloat(a.priceChangePercent));
        $('#gainersList').innerHTML = sorted.slice(0,6).map(t=>`
          <div class="mini-item" data-sym="${t.symbol}">
            <span>${t.symbol.replace('USDT','')}</span>
            <span class="chg up">+${parseFloat(t.priceChangePercent).toFixed(2)}%</span>
          </div>`).join('');
        $('#losersList').innerHTML = sorted.slice(-6).reverse().map(t=>`
          <div class="mini-item" data-sym="${t.symbol}">
            <span>${t.symbol.replace('USDT','')}</span>
            <span class="chg down">${parseFloat(t.priceChangePercent).toFixed(2)}%</span>
          </div>`).join('');
        [...$$('#gainersList .mini-item, #losersList .mini-item')].forEach(el=>el.onclick=()=>Chart.changeSymbol(el.dataset.sym,0));
      }, 2000);

      // News (CoinGecko status / simple feed)
      try{
        const r = await fetch('https://cryptopanic.com/api/free/v1/posts/?auth_token=free&kind=news');
        // Cryptopanic free token may not work; fallback
        throw new Error('skip');
      }catch(e){
        $('#newsList').innerHTML = `
          <div class="news-item"><div class="nt">Live market data from Binance</div><div class="nd">Real-time prices, 24h stats, and WebSocket updates</div></div>
          <div class="news-item"><div class="nt">Paper trading enabled</div><div class="nd">Practice with $10,000 virtual balance — no real money</div></div>
          <div class="news-item"><div class="nt">SMC analysis active</div><div class="nd">BOS, CHoCH, Order Blocks, FVGs computed from candles</div></div>
          <div class="news-item"><div class="nt">Indicators library</div><div class="nd">SMA, EMA, RSI, MACD, Bollinger, Supertrend and more</div></div>
        `;
      }
    }
  };

  /* ============ UI ============ */
  const UI = {
    init(){
      this.bindTopbar();
      this.bindToolbar();
      this.bindTerminal();
      this.bindRightPanel();
      this.bindModals();
      this.bindKeyboard();
      this.bindResize();
      this.applyTheme();
      this.updateSymbolDisplay();
      this.renderIndicatorModal();
      this.renderSMCModal();
    },
    bindTopbar(){
      $$('.top-btn').forEach(b=>b.onclick=()=>{
        $$('.top-btn').forEach(x=>x.classList.remove('active'));
        b.classList.add('active');
      });
      $('#symbolBtn').onclick = ()=>$('#symbolDropdown').classList.toggle('hidden');
      document.addEventListener('click', e=>{
        if(!e.target.closest('.symbol-picker')) $('#symbolDropdown').classList.add('hidden');
      });
      $('#symbolSearch').oninput = e=>this.renderSymbolList(e.target.value);
      this.renderSymbolList('');

      $$('.tf-btn').forEach(b=>b.onclick=()=>Chart.changeTimeframe(b.dataset.tf));
      $$('.ctype-btn').forEach(b=>b.onclick=()=>Chart.changeChartType(b.dataset.ctype));

      $('#themeToggle').onclick = ()=>{
        state.theme = state.theme==='dark'?'light':'dark';
        this.applyTheme();
        Chart.buildLayout();
        Chart.instances.forEach((inst,i)=>Chart.loadChart(i));
        Chart.updateRealtime();
        Storage.save();
      };
      $('#layoutBtn').onclick = ()=>$('#layoutModal').classList.remove('hidden');
      $$('#layoutModal [data-layout]').forEach(b=>b.onclick=()=>{
        Chart.setLayout(b.dataset.layout);
        $('#layoutModal').classList.add('hidden');
      });
      $('#fullscreenBtn').onclick = ()=>{
        if(!document.fullscreenElement) document.documentElement.requestFullscreen();
        else document.exitFullscreen();
      };
      $('#settingsBtn').onclick = ()=>toast('Settings: use theme toggle, layout, and indicators menus','info');
      $('#indicatorBtn').onclick = ()=>$('#indicatorModal').classList.remove('hidden');
      $('#smcBtn').onclick = ()=>$('#smcModal').classList.remove('hidden');
      $('#alertBtn').onclick = ()=>{
        $$('.t-tab').forEach(t=>t.classList.toggle('active', t.dataset.tab==='alerts'));
        $$('.t-pane').forEach(p=>p.classList.toggle('active', p.dataset.pane==='alerts'));
      };
      $('#screenshotBtn').onclick = ()=>Chart.screenshot();
      $('#resetZoomBtn').onclick = ()=>{
        Chart.instances.forEach(inst=>{
          if(inst) inst.chart.timeScale().fitContent();
        });
      };
    },
    renderSymbolList(filter=''){
      const list = $('#symbolList');
      const f = filter.toUpperCase();
      const symbols = state.watchlist.concat(['ETHUSDT','BNBUSDT','SOLUSDT','XRPUSDT','ADAUSDT'])
        .filter((v,i,a)=>a.indexOf(v)===i)
        .filter(s=>s.includes(f))
        .slice(0,30);
      list.innerHTML = symbols.map(s=>{
        const t = state.tickerData[s]||{};
        return `<div class="dropdown-item" data-sym="${s}">
          <div><span class="sym">${s}</span></div>
          <div class="nm">${fmtPrice(t.lastPrice)}</div>
        </div>`;
      }).join('');
      list.querySelectorAll('.dropdown-item').forEach(el=>el.onclick=()=>{
        Chart.changeSymbol(el.dataset.sym, 0);
        $('#symbolDropdown').classList.add('hidden');
      });
    },
    updateSymbolDisplay(){
      $('#symbolName').textContent = state.symbol;
      const base = state.symbol.replace('USDT','').replace('BUSD','');
      const icons = {BTC:'₿',ETH:'Ξ',BNB:'Ⓑ',SOL:'◎',XRP:'✕',ADA:'₳',DOGE:'Ð'};
      $('#symbolIcon').textContent = icons[base]||'◆';
    },
    bindToolbar(){
      $$('.tool-btn[data-tool]').forEach(b=>b.onclick=()=>{
        $$('.tool-btn').forEach(x=>x.classList.remove('active'));
        b.classList.add('active');
        state.currentTool = b.dataset.tool;
        if(state.currentTool!=='cursor') toast(`Select two points for ${state.currentTool}`,'info',2000);
      });
      $('#undoBtn').onclick = ()=>Drawings.undo();
      $('#redoBtn').onclick = ()=>Drawings.redo();
      $('#clearDrawings').onclick = ()=>{if(confirm('Clear all drawings?'))Drawings.clear()};
      $('#lockDrawings').onclick = ()=>{
        state.drawingLocked = !state.drawingLocked;
        toast(state.drawingLocked?'Drawings locked':'Drawings unlocked','info');
        Chart.instances.forEach(i=>i&&Drawings.redraw(i));
      };
    },
    bindTerminal(){
      $$('.t-tab').forEach(t=>t.onclick=()=>{
        $$('.t-tab').forEach(x=>x.classList.remove('active'));
        t.classList.add('active');
        $$('.t-pane').forEach(p=>p.classList.toggle('active', p.dataset.pane===t.dataset.tab));
      });
      // Terminal resizer
      const resizer = $('#terminalResizer');
      const term = $('#terminal');
      let startY, startH;
      resizer.onmousedown = e=>{
        startY=e.clientY;startH=term.offsetHeight;
        const move = ev=>{term.style.height=Math.max(140,Math.min(window.innerHeight*0.6,startH+(startY-ev.clientY)))+'px';Chart.resize()};
        const up = ()=>{document.removeEventListener('mousemove',move);document.removeEventListener('mouseup',up)};
        document.addEventListener('mousemove',move);
        document.addEventListener('mouseup',up);
      };
    },
    bindRightPanel(){
      $$('.p-tab').forEach(t=>t.onclick=()=>{
        $$('.p-tab').forEach(x=>x.classList.remove('active'));
        t.classList.add('active');
        $$('.p-pane').forEach(p=>p.classList.toggle('active', p.dataset.ppane===t.dataset.ptab));
      });
      $('#wlSearch').oninput = ()=>Watchlist.render();
      $('#wlSort').onchange = ()=>Watchlist.render();
    },
    bindModals(){
      $$('.modal-close').forEach(b=>b.onclick=()=>b.closest('.modal').classList.add('hidden'));
      $$('.modal').forEach(m=>m.onclick=e=>{if(e.target===m)m.classList.add('hidden')});
    },
    bindKeyboard(){
      document.addEventListener('keydown', e=>{
        if(e.target.tagName==='INPUT') return;
        if(e.ctrlKey && e.key==='z'){e.preventDefault();Drawings.undo()}
        else if(e.ctrlKey && e.key==='y'){e.preventDefault();Drawings.redo()}
        else if(e.key==='Escape'){state.currentTool='cursor';$$('.tool-btn').forEach(b=>b.classList.toggle('active',b.dataset.tool==='cursor'));$$('.modal').forEach(m=>m.classList.add('hidden'))}
        else if(e.key==='i') $('#indicatorModal').classList.toggle('hidden');
        else if(e.key==='a') $('#alertModal').classList.toggle('hidden');
        else if(e.key==='f') document.documentElement.requestFullscreen?.();
        else if(e.key==='v'){$('.tool-btn[data-tool="cursor"]').click()}
      });
    },
    bindResize(){
      window.addEventListener('resize', ()=>Chart.resize());
      new ResizeObserver(()=>Chart.resize()).observe($('#chartLayout'));
    },
    applyTheme(){
      document.documentElement.dataset.theme = state.theme;
    },
    updateOHLC(d){
      $('#ohlcO').textContent = fmtPrice(d.open);
      $('#ohlcH').textContent = fmtPrice(d.high);
      $('#ohlcL').textContent = fmtPrice(d.low);
      $('#ohlcC').textContent = fmtPrice(d.close);
      const chg = d.close-d.open;
      const pct = (chg/d.open)*100;
      const el = $('#ohlcD');
      el.textContent = `${chg>=0?'+':''}${fmtPrice(chg)} (${pct>=0?'+':''}${pct.toFixed(2)}%)`;
      el.className = chg>=0?'up':'down';
      $('#ohlcV').textContent = fmtVol(d.volume);
    },
    updateStatsFromData(d){
      $('#statPrice').textContent = fmtPrice(d.close);
      const chg = d.close-d.open;
      const el = $('#statChange');
      el.textContent = `${chg>=0?'+':''}${((chg/d.open)*100).toFixed(2)}%`;
      el.className = 'stat-val ' + (chg>=0?'up':'down');
      $('#statHigh').textContent = fmtPrice(d.high);
      $('#statLow').textContent = fmtPrice(d.low);
      $('#statVol').textContent = fmtVol(d.volume);
    },
    updateStatsFromTicker(t){
      $('#statPrice').textContent = fmtPrice(t.lastPrice);
      const el = $('#statChange');
      el.textContent = `${parseFloat(t.priceChangePercent)>=0?'+':''}${parseFloat(t.priceChangePercent).toFixed(2)}%`;
      el.className = 'stat-val ' + (parseFloat(t.priceChangePercent)>=0?'up':'down');
      $('#statHigh').textContent = fmtPrice(t.highPrice);
      $('#statLow').textContent = fmtPrice(t.lowPrice);
      $('#statVol').textContent = fmtVol(t.quoteVolume);
    },
    renderIndicatorModal(){
      const list = $('#indicatorList');
      list.innerHTML = Indicators.LIB.map(ind=>{
        const active = state.indicators.find(i=>i.id===ind.id);
        return `<div class="ind-item ${active?'active':''}" data-id="${ind.id}">
          <div>
            <div class="ind-name">${ind.name}</div>
            <div class="ind-desc">${ind.desc}</div>
          </div>
          <button>${active?'Remove':'Add'}</button>
        </div>`;
      }).join('');
      list.querySelectorAll('.ind-item').forEach(el=>{
        el.onclick = ()=>{
          const id = el.dataset.id;
          if(state.indicators.find(i=>i.id===id)) Indicators.removeIndicator(id);
          else Indicators.addIndicator(id);
        };
      });
      const activeNames = state.indicators.map(i=>i.id.toUpperCase()).join(', ') || 'None';
      $('#activeIndicators').textContent = activeNames;
    },
    renderSMCModal(){
      const opts = $('#smcOptions');
      const items = [
        {k:'structure',l:'Swing Highs/Lows'},
        {k:'bos',l:'Break of Structure'},
        {k:'choch',l:'Change of Character'},
        {k:'ob',l:'Order Blocks'},
        {k:'fvg',l:'Fair Value Gaps'},
        {k:'liquidity',l:'Liquidity Levels'}
      ];
      opts.innerHTML = items.map(it=>`
        <div class="smc-opt">
          <label>${it.l}</label>
          <div class="switch ${state.smc[it.k]?'on':''}" data-key="${it.k}"></div>
        </div>`).join('');
      opts.querySelectorAll('.switch').forEach(s=>s.onclick=()=>{
        SMC.toggle(s.dataset.key);
        s.classList.toggle('on');
      });
    }
  };

  /* ============ BOOT ============ */
  async function boot(){
    Storage.load();
    UI.init();
    Trading.init();
    Alerts.init();
    Chart.buildLayout();
    // Load default timeframes button state
    $$('.tf-btn').forEach(b=>b.classList.toggle('active', b.dataset.tf===state.timeframe));
    $$('.ctype-btn').forEach(b=>b.classList.toggle('active', b.dataset.ctype===state.chartType));

    await Chart.loadChart(0);
    Chart.updateRealtime();
    Watchlist.init();
    Market.init();

    // Periodic save
    setInterval(()=>Storage.save(), 15000);
  }

  return {boot};
})();

document.addEventListener('DOMContentLoaded', () => KOLATI.boot());