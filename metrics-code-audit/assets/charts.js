(function () {
  'use strict';

  var cs = getComputedStyle(document.documentElement);
  function cv(name) { return cs.getPropertyValue(name).trim() || undefined; }

  var critical = cv('--critical') || '#cf222e';
  var medium   = cv('--medium')   || '#bf870a';
  var low      = cv('--low')      || '#2563eb';
  var accent   = cv('--accent')   || '#2563eb';
  var accent2  = cv('--accent2')  || '#d97706';
  var success  = cv('--success')  || '#1a7f37';
  var ink      = cv('--ink')      || '#1f2328';
  var muted    = cv('--muted')    || '#656d76';

  var fontFamily = "'InstrumentSans', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif";

  var charts = [];

  function initChart(id, option) {
    var dom = document.getElementById(id);
    if (!dom) return null;
    var chart = echarts.init(dom, null, { renderer: 'svg' });
    chart.setOption(option);
    charts.push(chart);
    return chart;
  }

  // 1. Severity Distribution - Pie Chart
  initChart('chart-severity', {
    tooltip: {
      trigger: 'item',
      formatter: '{b}: {c} ({d}%)'
    },
    legend: {
      bottom: 10,
      textStyle: { fontFamily: fontFamily, color: muted, fontSize: 13 }
    },
    series: [{
      type: 'pie',
      radius: ['42%', '70%'],
      center: ['50%', '45%'],
      avoidLabelOverlap: true,
      itemStyle: {
        borderRadius: 6,
        borderColor: '#ffffff',
        borderWidth: 3
      },
      label: {
        show: true,
        formatter: '{b}\n{c} ({d}%)',
        fontFamily: fontFamily,
        color: ink,
        fontSize: 13
      },
      emphasis: {
        label: { show: true, fontSize: 15, fontWeight: 'bold' }
      },
      data: [
        { value: 6, name: '严重', itemStyle: { color: critical } },
        { value: 4, name: '中等', itemStyle: { color: medium } },
        { value: 7, name: '低',   itemStyle: { color: low } }
      ]
    }],
    animation: false
  });

  // 2. Category Distribution - Bar Chart
  initChart('chart-category', {
    tooltip: {
      trigger: 'axis',
      axisPointer: { type: 'shadow' }
    },
    grid: {
      left: '3%', right: '4%', bottom: '8%', top: '8%',
      containLabel: true
    },
    xAxis: {
      type: 'category',
      data: ['并发安全', '资源泄漏', '异常处理', '代码质量', '测试规范'],
      axisLabel: {
        fontFamily: fontFamily,
        color: muted,
        fontSize: 12
      },
      axisLine: { lineStyle: { color: '#d0d7de' } },
      axisTick: { show: false }
    },
    yAxis: {
      type: 'value',
      minInterval: 1,
      axisLabel: {
        fontFamily: fontFamily,
        color: muted,
        fontSize: 12
      },
      splitLine: { lineStyle: { color: '#f0f0f0', type: 'dashed' } },
      axisLine: { show: false },
      axisTick: { show: false }
    },
    series: [{
      type: 'bar',
      barWidth: '50%',
      data: [
        { value: 4, itemStyle: { color: critical } },
        { value: 2, itemStyle: { color: '#e67e22' } },
        { value: 2, itemStyle: { color: medium } },
        { value: 6, itemStyle: { color: accent } },
        { value: 3, itemStyle: { color: muted } }
      ],
      itemStyle: {
        borderRadius: [4, 4, 0, 0]
      },
      label: {
        show: true,
        position: 'top',
        fontFamily: fontFamily,
        color: ink,
        fontSize: 13,
        fontWeight: 'bold'
      }
    }],
    animation: false
  });

  // 3. Architecture Quality Radar Chart
  initChart('chart-radar', {
    tooltip: {},
    radar: {
      indicator: [
        { name: '设计模式', max: 10 },
        { name: '并发安全', max: 10 },
        { name: '可扩展性', max: 10 },
        { name: '代码复用', max: 10 },
        { name: '可测试性', max: 10 },
        { name: '异常处理', max: 10 },
        { name: '资源管理', max: 10 }
      ],
      shape: 'polygon',
      splitNumber: 5,
      axisName: {
        fontFamily: fontFamily,
        color: muted,
        fontSize: 12
      },
      splitLine: { lineStyle: { color: '#e8e8e8' } },
      splitArea: {
        show: true,
        areaStyle: { color: ['#ffffff', '#f8f9fa'] }
      },
      axisLine: { lineStyle: { color: '#d0d7de' } }
    },
    series: [{
      type: 'radar',
      data: [{
        value: [7, 5, 7, 4, 3, 4, 5],
        name: '架构质量评分',
        symbol: 'circle',
        symbolSize: 6,
        lineStyle: { color: accent, width: 2 },
        itemStyle: { color: accent },
        areaStyle: {
          color: 'rgba(37, 99, 235, 0.15)'
        }
      }],
      emphasis: {
        lineStyle: { width: 3 },
        areaStyle: { color: 'rgba(37, 99, 235, 0.25)' }
      }
    }],
    animation: false
  });

  // Resize handler
  window.addEventListener('resize', function () {
    charts.forEach(function (c) { c.resize(); });
  });
})();
