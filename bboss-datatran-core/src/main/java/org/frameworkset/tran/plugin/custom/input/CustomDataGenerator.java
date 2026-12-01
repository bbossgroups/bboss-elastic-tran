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

import java.util.List;
import java.util.Map;

/**
 *
 * @author biaoping.yin
 * @Date 2026/11/24
 */
public interface CustomDataGenerator extends MetaDatasInterface{
	/**
	 * 获取自定义生成的数据
	 * 分页模式下：一旦发生错误必须抛出异常，禁止返回 null 或空集合，避免出现死循环
	 * 
	 * @param generatorContext
	 * @return
	 */
	List<Map<String, Object>> generateData(GeneratorContext generatorContext);
	

	/**
	 * 是否分页获取数据
	 * @return
	 */
	default boolean isPaging(){
		return false;
	}
}
