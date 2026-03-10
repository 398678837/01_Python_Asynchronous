# 第一步：导入必要的库
import asyncio
import os
import pandas as pd
import logging
from datetime import datetime
import glob

# 第二步：配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('data_cleaning.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# 第三步：创建AsyncDataCleaner类
class AsyncDataCleaner:
    def __init__(self, raw_dir='data/raw', processed_dir='data/processed'):
        self.raw_dir = raw_dir
        self.processed_dir = processed_dir
        # 确保输出目录存在
        os.makedirs(self.processed_dir, exist_ok=True)
    
    # 第四步：添加处理单个文件的异步方法
    async def process_file(self, file_path):
        """异步处理单个文件"""
        try:
            logger.info(f"开始处理文件: {file_path}")
            
            # 根据文件扩展名读取
            file_ext = os.path.splitext(file_path)[1].lower()
            
            if file_ext == '.csv':
                df = pd.read_csv(file_path)
            elif file_ext in ['.xlsx', '.xls']:
                df = pd.read_excel(file_path)
            else:
                logger.warning(f"不支持的文件类型: {file_ext}")
                return None
            
            # 数据清洗
            df = await self.clean_data(df)
            
            # 生成输出文件名
            base_name = os.path.basename(file_path)
            output_file = os.path.join(self.processed_dir, f"cleaned_{base_name}")
            
            # 保存文件
            await self.save_file(df, output_file, file_ext)
            
            logger.info(f"文件处理完成: {output_file}")
            return df
            
        except Exception as e:
            logger.error(f"处理文件 {file_path} 时出错: {str(e)}")
            return None
    
    # 第五步：添加数据清洗方法
    async def clean_data(self, df):
        """数据清洗逻辑"""
        # 1. 先处理文本列：去空格
        for col in df.select_dtypes(include=['object']).columns:
            df[col] = df[col].fillna('').astype(str).str.strip()
        
        # 2. 处理数值列：补0
        for col in df.select_dtypes(include=['number']).columns:
            df[col] = df[col].fillna(0)
        
        # 3. 去除空行（处理后再去除，确保包含空格的空行也能被识别）
        # 检查每一行是否全部为空或为0
        def is_empty_row(row):
            for val in row:
                if isinstance(val, str) and val.strip():
                    return False
                elif isinstance(val, (int, float)) and val != 0:
                    return False
            return True
        
        # 过滤掉空行
        df = df[~df.apply(is_empty_row, axis=1)]
        
        # 4. 去除空列
        df = df.dropna(axis=1, how='all')
        
        # 5. 去重（确保数据类型一致）
        # 先将所有列转换为字符串再去重，避免数据类型差异导致的去重失败
        df_str = df.astype(str)
        # 获取去重后的索引
        unique_indices = df_str.drop_duplicates().index
        # 根据索引获取去重后的数据
        df = df.loc[unique_indices]
        
        return df
    
    # 第六步：添加保存文件的方法
    async def save_file(self, df, output_file, file_ext):
        """保存文件"""
        if file_ext == '.csv':
            df.to_csv(output_file, index=False)
        elif file_ext in ['.xlsx', '.xls']:
            df.to_excel(output_file, index=False)
    
    # 第七步：添加合并结果的方法
    async def merge_results(self):
        """合并所有处理后的文件"""
        try:
            logger.info("开始合并处理结果")
            
            all_files = glob.glob(os.path.join(self.processed_dir, 'cleaned_*'))
            if not all_files:
                logger.warning("没有处理后的文件可供合并")
                return
            
            # 读取所有处理后的文件
            dfs = []
            for file in all_files:
                file_ext = os.path.splitext(file)[1].lower()
                if file_ext == '.csv':
                    dfs.append(pd.read_csv(file))
                elif file_ext in ['.xlsx', '.xls']:
                    dfs.append(pd.read_excel(file))
            
            # 合并数据
            if dfs:
                merged_df = pd.concat(dfs, ignore_index=True)
                merged_file = os.path.join(self.processed_dir, f"merged_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv")
                merged_df.to_csv(merged_file, index=False)
                logger.info(f"结果合并完成: {merged_file}")
            
        except Exception as e:
            logger.error(f"合并结果时出错: {str(e)}")
    
    # 第八步：添加主运行方法
    async def run(self):
        """运行整个清洗流程"""
        try:
            logger.info("开始批量数据清洗任务")
            
            # 获取所有需要处理的文件
            files = []
            for ext in ['*.csv', '*.xlsx', '*.xls']:
                files.extend(glob.glob(os.path.join(self.raw_dir, ext)))
            
            if not files:
                logger.warning("未找到需要处理的文件")
                return
            
            logger.info(f"找到 {len(files)} 个文件需要处理")
            
            # 异步处理所有文件
            tasks = [self.process_file(file) for file in files]
            await asyncio.gather(*tasks)
            
            # 合并结果
            await self.merge_results()
            
            logger.info("批量数据清洗任务完成")
            
        except Exception as e:
            logger.error(f"运行清洗任务时出错: {str(e)}")

# 第九步：添加主入口
if __name__ == "__main__":
    cleaner = AsyncDataCleaner()
    asyncio.run(cleaner.run())