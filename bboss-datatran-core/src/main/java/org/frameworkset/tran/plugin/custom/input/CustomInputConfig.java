package org.frameworkset.tran.plugin.custom.input;
/**
 * Copyright 2026 bboss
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

import org.frameworkset.tran.DataImportException;
import org.frameworkset.tran.DataTranPlugin;
import org.frameworkset.tran.DataTranPluginImpl;
import org.frameworkset.tran.config.ImportBuilder;
import org.frameworkset.tran.config.InputConfig;
import org.frameworkset.tran.context.ImportContext;
import org.frameworkset.tran.plugin.BaseConfig;
import org.frameworkset.tran.plugin.InputPlugin;
import org.frameworkset.tran.record.CommonData;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.frameworkset.tran.metrics.job.MetricsConfig.DEFAULT_metricsInterval;

/**
 * 自定义输入插件：用户自定义数据生成逻辑，然后将生成的数据，推送到数据处理管道
 * 需要沿用现有数据增量状态管理逻辑
 * @author biaoping.yin
 * @Date 2026/11/23
 */
public class CustomInputConfig extends BaseConfig<CustomInputConfig> implements InputConfig<CustomInputConfig> {
	
	private CustomPluginInit customPluginInit;
	private CustomPluginDestroy customPluginDestroy;
	private StatusTableIdInit statusTableIdInit;
	

	
	private int pageSize = 1000;
	
	
	/**
	 * 默认十分钟执行一次拦截器监控数据afterCall方法
	 */
	private long metricsInterval = DEFAULT_metricsInterval;
	
	private CustomDataGenerator customDataGenerator ;
	private CustomAsynDataGenerator customAsynDataGenerator ;
	private boolean async;
	
	@Override
	public void build(ImportContext importContext, ImportBuilder importBuilder) {
		if(customDataGenerator == null && customAsynDataGenerator == null){
			throw new DataImportException("customDataGenerator can not be null");
		}
		else if(customDataGenerator != null && customAsynDataGenerator != null){
			throw new DataImportException("customDataGenerator and customAsynDataGenerator can not be not null at the same time");
		}
		if(customDataGenerator != null && customDataGenerator.isPaging()){
			if(this.pageSize <= 0){
				throw new DataImportException("pageSize can not be less than or equal to 0");
			}
		}
		if(customAsynDataGenerator != null){
			async = true;
		}
	}
	
	public boolean isAsync() {
		return async;
	}
	
	@Override
	public InputPlugin getInputPlugin(ImportContext importContext) {
		return new CustomInputDatatranPlugin(importContext);
	}
	
	/**
	 * 初始化自定义输入插件依赖的资源，譬如各种数据源等等
	 * ，在作业结束时，会对这些资源进行销毁
	 * @param customPluginInit
	 */
	public CustomInputConfig setCustomPluginInit(CustomPluginInit customPluginInit){
		this.customPluginInit = customPluginInit;
		return this;
		
	}
	/**
	 * 作业结束时，销毁初始化自定义输入插件依赖的资源，譬如各种数据源等等
	 * @param customPluginDestroy
	 */
	public CustomInputConfig setCustomPluginDestroy(CustomPluginDestroy customPluginDestroy){
		this.customPluginDestroy = customPluginDestroy;
		return this;
		
	}
	
	public CustomPluginDestroy getCustomPluginDestroy() {
		return customPluginDestroy;
	}
	public CustomPluginInit getCustomPluginInit() {
		return customPluginInit;
	}
	public CustomInputConfig setStatusTableIdInit(StatusTableIdInit statusTableIdInit) {
		this.statusTableIdInit = statusTableIdInit;
		return this;
	}
	public StatusTableIdInit getStatusTableIdInit() {
		return statusTableIdInit;
	}
	public CustomDataGenerator getCustomDataGenerator() {
		return customDataGenerator;
	}
	
	public CustomInputConfig setCustomDataGenerator(CustomDataGenerator customDataGenerator) {
		this.customDataGenerator = customDataGenerator;
		return this;
	}
	
	public CustomInputConfig setCustomAsynDataGenerator(CustomAsynDataGenerator customAsynDataGenerator) {
		this.customAsynDataGenerator = customAsynDataGenerator;
		return this;
	}
	
	public CustomAsynDataGenerator getCustomAsynDataGenerator() {
		return customAsynDataGenerator;
	}
	
	public void appendData(Map<String, Object> data){
		if (customAsynDataGenerator == null) {
			throw new DataImportException("customAsynDataGenerator can not be null");
		}
		customAsynDataGenerator.appendData(data);
	}
	@Override
	public DataTranPlugin buildDataTranPlugin(ImportContext importContext){
		if(async) {
			DataTranPlugin dataTranPlugin = new CustomDataTranPluginImpl(importContext);
			return dataTranPlugin;
		}
		else{
			return new DataTranPluginImpl(importContext);
		}
	}
	public void appendDatas(List<Map<String, Object>> datas){
		if (customAsynDataGenerator == null) {
			throw new DataImportException("customAsynDataGenerator can not be null");
		}
		customAsynDataGenerator.appendDatas(datas);
	}
	public long getMetricsInterval() {
		return metricsInterval;
	}
	
	public CustomInputConfig setMetricsInterval(long metricsInterval) {
		this.metricsInterval = metricsInterval;
		return this;
	}
	public int getPageSize() {
		return pageSize;
	}
	
	public CustomInputConfig setPageSize(int pageSize) {
		this.pageSize = pageSize;
		return this;
	}
	
}
