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
import org.frameworkset.tran.record.CommonData;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 *
 * @author biaoping.yin
 * @Date 2026/11/24
 */
public class CustomAsynDataGenerator implements MetaDatasInterface{
	
	private CustomAsynResultSet customAsynResultSet;
	private CountDownLatch countDownLatch = new CountDownLatch(1);
	
	public void setCustomAsynResultSet(CustomAsynResultSet customAsynResultSet) {
		this.customAsynResultSet = customAsynResultSet;
		countDownLatch.countDown();
	}
	
//	public Map<String, Object> getMetaDatas(Map<String, Object> data){
//		return new LinkedHashMap<>();
//	}
	 
	public void appendData(Map<String, Object> data){
		List<Map<String, Object>> datas = new ArrayList<>(1);
		datas.add(data);
		this.appendDatas(datas);
	}
	
	public void appendDatas(List<Map<String, Object>> datas){
		try {
			countDownLatch.await(3000L, java.util.concurrent.TimeUnit.MILLISECONDS);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new DataImportException("",e);
		}
		if(customAsynResultSet != null) {
			customAsynResultSet.appendData(new CommonData(datas));
		}
		else
			throw new DataImportException("Please set customAsynResultSet");
	}
}
