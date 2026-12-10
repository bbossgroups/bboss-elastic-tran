package org.frameworkset.tran.metrics.job;
/**
 * Copyright 2020 bboss
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import com.frameworkset.util.SimpleStringUtil;
import org.frameworkset.tran.metrics.entity.KeyMetric;
import org.frameworkset.tran.metrics.entity.MapData;
import org.frameworkset.tran.metrics.entity.MetricKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.locks.ReentrantLock;

/**
 * <p>Description: </p>
 * <p></p>
 * <p>Copyright (c) 2020</p>
 * @Date 2020/5/28 20:42
 * @author biaoping.yin
 * @version 1.0
 */
public abstract class KeyMetrics extends BaseKeyMetrics implements BaseMetrics {
	private String metricsName = "KeyMetrics";
	private ReentrantLock lock = new ReentrantLock();
	private static Logger logger = LoggerFactory.getLogger(KeyMetrics.class);
	protected void initKeyMetric(KeyMetric keyMetric, MapData data, String metricsKey){
//		keyMetric.setDataTime(data.metricsDataTime(new MetricKey(metricsKey)));
//		keyMetric.setSlotTime(new Date());
//		keyMetric.setMetric(metricsKey);
//		keyMetric.init(data);
        initKeyMetric(  keyMetric,   data, new MetricKey(metricsKey));
	}

    protected void initKeyMetric(KeyMetric keyMetric, MapData data, MetricKey metricsKey){
        keyMetric.setDataTime(data.metricsDataTime(metricsKey));
        keyMetric.setSlotTime(new Date());
        keyMetric.setMetric(metricsKey.getMetricKey());
        keyMetric.init(data);
    }

	@Override
	public void setMetricsName(String metricsName) {
		this.metricsName = metricsName;
	}
    public KeyMetric metric(String metricsKey, MapData data, KeyMetricBuilder metricBuilder){
        return metric(new MetricKey( metricsKey),  data,  metricBuilder);
    }
    public KeyMetric metric(MetricKey metricsKey, MapData data, KeyMetricBuilder metricBuilder)  {
		if(!metricBuilder.validateData( data)){
			if(logger.isDebugEnabled())
				logger.debug("data validate failed:{}", SimpleStringUtil.object2json(data.getData()));
			return null;
		}
		KeyMetric keyMetric = null;
		KeyMetricsContainer keyMetricsContainerTemp;
		KeyMetricsContainer persistent = null;
		lock.lock();
		try {
			/**
			 * s0/s1是交换区域，必须在锁内读取，锁外读取到的容器可能在读取之后被交换，
			 * 会导致同一个指标key在两个容器中各创建一份指标，统计结果被拆分并且重复持久化
			 */
			keyMetricsContainerTemp = keyMetricsContainerS0;
			keyMetric = keyMetricsContainerTemp.getKeyMetric(metricsKey.getMetricKey());
			if(keyMetric == null){
				keyMetric = keyMetricsContainerS1.getKeyMetric(metricsKey.getMetricKey());
			}
			if(keyMetric == null){
				keyMetric =  metricBuilder.build();
                keyMetric.setMetricsLogAPI(this.getMetricsLogAPI());
				initKeyMetric(keyMetric,data,metricsKey);

				boolean isFull = !keyMetricsContainerTemp.putKeyMetric(metricsKey.getMetricKey(),keyMetric);
				if(isFull){
					if(keyMetricsContainerS1.isEmpty()) {//交换分区s0和s1
						keyMetricsContainerS0 = keyMetricsContainerS1;
						keyMetricsContainerS1 = keyMetricsContainerTemp;
					}
					else{
						persistent = keyMetricsContainerS1;
						keyMetricsContainerS1 = keyMetricsContainerTemp;
						keyMetricsContainerS0 = buildKeyMetricsContainer();
					}
				}

			}


			/**
			 * 指标累加必须在锁内完成：s0/s1容器可能在释放锁之后被其他线程交换并提交持久化，
			 * 锁外累加会把数据累加到已经持久化过的容器上，导致这部分指标丢失
			 */
			keyMetric.increment(data);
		}
		finally {
			lock.unlock();
		}
		if(persistent != null){
			MetricUtil.persistentQuietly(metricsPersistent, persistent.getKeyMetric().values(), "KeyMetrics");
//			persistent(persistent);
		}


		return keyMetric;

	}







	@Override
	protected void initMetrics(){

		KeyMetricsPersistent metricsPersistent = new KeyMetricsPersistent();
		metricsPersistent.setPersistent(this);
		metricsPersistent.init();
		this.setMetricsPersistent(metricsPersistent);

//		ShutdownUtil.addShutdownHook(new Runnable() {
//			@Override
//			public void run() {
//				stopMetrics();
//			}
//		});
	}
	/**
	 * 强制执行所有指标数据持久化操作
	 */
    @Override
	public void forceFlush(boolean clearMetricsKey,boolean waitComplete){
        long s = System.currentTimeMillis();
        List<KeyMetricsContainer> containers = new ArrayList<>(2);
        lock.lock();
		try {

			if (!keyMetricsContainerS0.isEmpty()) {
				containers.add(keyMetricsContainerS0);
				keyMetricsContainerS0 = buildKeyMetricsContainer();
			}

			if (!keyMetricsContainerS1.isEmpty()) {
				containers.add(keyMetricsContainerS1);
				keyMetricsContainerS1 = buildKeyMetricsContainer();
			}
		}
		finally {
			lock.unlock();
		}
		/**
		 * 持久化任务提交放到锁外执行，避免线程池提交阻塞指标写入线程
		 */
		List<Future> futures = new ArrayList<>(containers.size());
		for(KeyMetricsContainer container:containers){
			futures.add(persistent(container));
		}
		/**
		 * s0和s1可能同时提交持久化任务，必须等待全部任务完成，
		 * 只等待最后一个任务会导致waitComplete=true时仍然有数据没有落库就返回
		 */
        if(waitComplete){
            MetricUtil.awaitFutures(futures);
        }
        logger.info("Force Flush keymetrics complete elapse:{} ms.",System.currentTimeMillis() - s);

	}

    private boolean stoped;
    private Object stopLock = new Object();
    @Override
    public void stopMetrics(){
        if(stoped){
            return;
        }
        synchronized (stopLock){
            if(stoped)
                return;
            stoped = true;
        }
		forceFlush(true,true);
        if(metricsPersistent != null)
            metricsPersistent.stop();
	}




}
