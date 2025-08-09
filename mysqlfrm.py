# -*- coding: utf-8 -*-
#!/usr/bin/env python3
# 参考的mysql的 mysqlfrm
# 要求python3   原版是python2就行的(注意python2 的 int/int = int).
import sys,os,struct
import datetime

try:
	filename = sys.argv[1] #懒得判断了
except:
	print(f"python3 {sys.argv[0]} xxxx.frm")
	sys.exit(1)



# 一堆常量....
ENGINE_LIST = ["UNKNOWN","ISAM","HASH","MISAM","PISAM","RMS_ISAM","HEAP","ISAM","MERGE","MYISAM","MERGE","BDB","INNODB","GEMINI","NDBCLUSTER","EXAMPLE","ARCHIVE","CSV","FEDERATED","BLACKHOLE","PARTITION","BINLOG","SOLID","PBXT","FUNCTION","MEMCACHE","FALCON","MARIA","PERFORMANCE_SCHEMA"]
COL_TYPE = {0: ('decimal', None), 1: ('tinyint', 1), 2: ('smallint', 2), 3: ('int', 4), 4: ('float', 4), 5: ('double', 8), 6: ('NULL', 0), 7: ('timestamp', 4), 8: ('bigint', 8), 9: ('mediumint', 3), 10: ('date', 4), 11: ('time', 3), 12: ('datetime', 8), 13: ('year', 1), 14: ('date', 3), 15: ('varchar', -1), 16: ('bit', -2), 17: ('timestamp', 4), 18: ('datetime', 8), 19: ('time', 3), 246: ('decimal', None), 247: ('enum', 0), 248: ('set', 0), 249: ('tinyblob', 9), 250: ('mediumblob', 11), 251: ('longblob', 12), 252: ('blob', 10), 253: ('varchar', -1), 254: ('char', None), 255: ('geometry', 12)}
_TABLE_TYPE = 0x01fe   # Magic number for table .frm files
_VIEW_TYPE = 0x5954    # Magic number for view .frm files
_FIELD_NR_MASK = 16383
_HA_USES_COMMENT = 4096
_HEADER_FORMAT = "<BBBBHHIHHIHHHHHBBIBBBBBIIIIBBBHH"
_COL_DATA = "<BBBBBBBBBBBBBBBH"
_KEY_ALG = ['UNDEFINED', 'BTREE', 'RTREE', 'HASH', 'FULLTEXT']

class mysqlfrm(object):
	def __init__(self,):
		self.offset = 0
		self.bdata = b""
		self.filename = ""
		self.f = None
		self.DEBUG = True

	def debug(self,*argv,):
		if self.DEBUG:
			msg = f"[{datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] [DEBUG] {' '.join([ str(x) for x in argv ])}\n"
			sys.stderr.write(msg)

	def open(self,filename):
		self.filename = filename
		try:
			self.f = open(filename,'rb')
		except Exception as e:
			self.debug(str(e))
			return False
		return True

	def close(self,):
		try:
			self.f.close()
		except:
			pass

	def _read_header(self):
		self.debug("\n==== READ HEADER =====")
		file_type = self.read(2)
		self.file_type = file_type
		self.debug(f"FILE TYPE:{file_type} (510 : TABLE   22868 : VIEW)")
		if file_type != _TABLE_TYPE:
			self.debug("仅支持 表")
			sys.exit(1) # raise mysqlfrm_error not_support

		header = self.read_format(_HEADER_FORMAT,64)
		self.debug(f"header: {header}")
		engine_name = ENGINE_LIST[header[1]]
		self.debug(f"ENGINE NAME: {engine_name}")
		self.engine_name = engine_name
		self.general_data = {
			'frm_version': header[0],
			'legacy_db_type': engine_name,
			'IO_SIZE': header[4],
			'length': header[6],
			'tmp_key_length': header[7],
			'rec_length': header[8],
			'max_rows': header[10],
			'min_rows': header[11],
			'db_create_pack': header[12] >> 8,  # only want 1 byte
			'key_info_length': header[13],
			'create_options': header[14],
			'frm_file_ver': header[16],
			'avg_row_length': header[17],
			'default_charset': header[18],
			'row_type': header[20],
			'charset_low': header[21],
			'table_charset': (header[21] << 8) + header[18],
			'key_length': header[24],
			'MYSQL_VERSION_ID': header[25],
			'extra_size': header[26],
			'default_part_eng': header[29],
			'key_block_size': header[30],
		}
		self.debug(f"general data:{self.general_data}")



	def _read_keys(self):
		self.debug("\n==== READ KEY =====")
		self.f.seek(self.general_data['IO_SIZE'])
		num_keys = self.read(1)
		if num_keys & 0x80:
			next_byte = self.read(1)
			num_keys = (next_byte << 7) | (num_keys & 0x7f)
			low = self.read(1)
			high = self.read(1)
			num_key_parts = low + (high << 8)
			self.read(2)
		else:
			num_key_parts = self.read(1)
			self.read(4)

		self.key_data = {
			'num_keys': num_keys, #索引数量
			'num_key_parts': num_key_parts, #索引相关的字段
			'key_names': [],
			'keys': [],
		}
		self.debug(f"索引数量: {self.key_data['num_keys']}   索引字段数:{self.key_data['num_key_parts']}")
		for i in range(0, self.key_data['num_keys']):
			key_info = {
				'flags': self.read(2),
				'key_length': self.read(2),
				'num_parts': self.read(1),
				'algorithm': self.read(1),
				'block_size': self.read(2),
				'key_parts': [],
				'comment': "",
			}
			self.debug(f"KEY INFO: {key_info}")
			for j in range(0, key_info['num_parts']):
				key_part_info = {
					'field_num' : self.read(2) & _FIELD_NR_MASK,
					'offset' : self.read(2) - 1,
					'key_type' : self.read(2) ,
					'key_part_flag' : self.read(1) ,
					'length' : self.read(2) ,
				}
				key_info['key_parts'].append(key_part_info)
				self.debug("key_part_info",key_part_info)
			self.key_data['keys'].append(key_info)
		terminator = self.f.read(1) #终止符. 不知道长度, 就这样读
		self.debug(f"terminator:{terminator}")
		for i in range(0, self.key_data['num_keys']):
			key_name = b""
			char_read = b""
			while char_read != terminator:
				char_read = struct.unpack("c", self.f.read(1))[0]
				if char_read != terminator:
					key_name += char_read
			self.key_data['key_names'].append(key_name.decode())

		self.debug(f"KEY_DATA: {self.key_data}")
		# 读注释
		# 索引就先不读注释了吧...
		self.f.read(1)


	def _read_default_values(self):
		self.debug("\n==== READ DEFAULT VALUE =====")
		self.debug(f"OFFSET : {self.f.tell()}")
		self.f.seek(self.general_data['IO_SIZE'] + self.general_data['tmp_key_length'] + 1,0)
		self.debug(f"OFFSET : {self.f.tell()}")
		num_bytes = self.general_data['rec_length']
		self.default_values = self.f.read(num_bytes)
		self.debug(f"num_bytes:{num_bytes}\n default_values:{self.default_values}")

	def _read_engine_data(self):
		self.debug("\n==== READ ENGINE DATA =====")
		offset = self.general_data['IO_SIZE'] + self.general_data['tmp_key_length'] + self.general_data['rec_length']
		self.debug(f"OFFSET : {self.f.tell()}")
		self.f.seek(offset+2,0)
		self.debug(f"OFFSET : {self.f.tell()}")

		engine_len = self.read(2)
		engine_str = self.read_char(engine_len)
		self.debug(f"ENGINE LEN:{engine_len}   ENGINE NAME:{engine_str}")
		self.engine_str = engine_str

	def _read_column_data(self):
		self.debug("\n==== READ COLUMN DATA =====")
		io_size = self.general_data['IO_SIZE']
		record_offset = io_size + self.general_data['tmp_key_length'] + self.general_data['rec_length']
		offset = ((int((record_offset + self.general_data['key_info_length']) / io_size) + 1) * io_size) + 258
		self.debug(f"OFFSET : {self.f.tell()}")
		self.f.seek(offset,0)
		self.debug(f"OFFSET : {self.f.tell()}")
		data = self.read_format("<HHHHHHHHHHHHH",26)
		self.num_cols = data[0]
		self.debug(f"字段数量: {self.num_cols}")
		self.col_metadata = {
			'num_cols': data[0],
			'pos': data[1],
			'unknown': data[2],
			'n_length': data[3],
			'interval_count': data[4],
			'interval_parts': data[5],
			'int_length': data[6],
			'com_length': data[8],
			'null_fields': data[12],
		}
		self.debug(f"COL METADATA: {self.col_metadata}")

		self.f.read(7)
		fields_per_screen  = self.read(1)
		self.debug(f"fields_per_screen:{fields_per_screen}")
		self.f.read(46)
		col_names = self._read_column_names(fields_per_screen)
		self.col_names = col_names
		self.debug(f"COL NAME: {col_names}")
		self.f.read(1)
		self.column_data = self._read_column_metadata()

		#读注释:
		col_len = 0
		for colname in col_names:
			col_len += len(colname) + 1
		self.debug("SKIP: ",self.f.read(col_len))
		self.f.read(2)
		for i in range(0, len(col_names)):
			if self.column_data[i]['comment_length'] > 0:
				self.column_data[i]['comment'] = self.read_char(self.column_data[i]['comment_length'])
				self.debug(f"{col_names[i]}  COMMENT: ",self.column_data[i]['comment'])

	def _read_column_names(self, fields_per_screen):
		screens_read = 1
		cols = []
		col_in_screen = 0
		for i in range(0, self.num_cols):
			if (col_in_screen == fields_per_screen):
				pass
			else:
				col_in_screen += 1
			col_len = self.read(1)
			col_data = self.read_char(col_len-1)
			self.debug(f"COLNO:{col_in_screen}  COLNAME:{col_data}")
			if (i < self.num_cols - 1):
				self.f.read(3)
			cols.append(col_data)
		return cols

	def _read_column_metadata(self,):
		column_data = []
		for i in range(0, self.num_cols):
			data = self.read_format(_COL_DATA, 17)
			data_type = COL_TYPE[data[13]]
			self.debug(f"DATA TYPE: {data_type}")
			col_def = {
				'field_length': data[2],  # 1, +3
				'bytes_in_col': int(data[3]) + (int(data[4]) << 8),
				'recpos': (int(data[6]) << 8) + (int(data[5])) + (int(data[4]) << 16),
				'unireg': data[7],  # 1, +8
				'flags': data[8],  # 1, +9
				'flags_extra': data[9],  # 1, +10
				'unireg_type': data[10],  # 1, +11
				'charset_low': data[11],  # 1, +12
				'interval_nr': data[12],  # 1, +13
				'field_type': data[13],  # 1, +14
				'field_type_name': data_type,
				'charset': data[14],  # 1, +15
				'comment_length': data[15],  # 2, +17
				'enums': [],
				'comment': "",
				'default': None,
			}
			self.debug(f"col_def: {col_def}")
			column_data.append(col_def)
		return column_data

	def _read_comment(self):
		self.debug("\n==== READ COMMENT =====")
		io_size = self.general_data['IO_SIZE']
		record_offset = io_size + self.general_data['tmp_key_length'] + self.general_data['rec_length']
		offset = ((int(record_offset / io_size) + 1) * io_size) + 46
		self.debug(f"OFFSET : {self.f.tell()}")
		self.f.seek(offset,0)
		self.debug(f"OFFSET : {self.f.tell()}")
		com_chars = self.read_char(self.read(1))
		self.debug(f"TABLE COMMENT: {com_chars}")
		self.comment_str = com_chars

	def _build_create_statement(self):
		self.debug("\n==== TO DDL =====")
		ddl = f"CREATE TABLE IF NOT EXISTS `{self.table_name}`(\n"
		#字段信息
		col = ""
		i = 0
		for x in self.column_data:
			col += f"  `{self.col_names[i]}` {x['field_type_name'][0]} "
			if x['field_type_name'][0] == "varchar":
				col += f"({int(x['field_length']/3)})" #都当作mb3
			col += f"{ 'COMMENT '+ repr(x['comment']) if x['comment_length'] > 0 else ''}"
			col += ",\n"
			i += 1
		col = col[:-2]
		ddl += col
		#索引信息
		idx = ",\n"
		for x in range(len(self.key_data['key_names'])):
			keyname = self.key_data['key_names'][x]
			if keyname == "PRIMARY":
				keyname = "PRIMARY KEY "
			else:
				keyname = f"KEY `{keyname}` "
			idx += f"{keyname}("
			idx += ",".join([ f"`{self.col_names[keypart['field_num']-1]}`" for keypart in self.key_data['keys'][x]['key_parts'] ])
			idx += "),\n"
		idx = idx[:-2]
		ddl += idx
		#存储引擎等
		ddl += f"\n) engine={self.engine_name} "
		ddl += f"COMMENT {repr(self.comment_str)}" if self.comment_str != "" else ""
		ddl += ";"
		return ddl

	def getddl(self,):
		self.table_name = os.path.basename(self.filename).split(".frm")[0]
		self._read_header()
		self._read_keys()
		self._read_default_values()
		self._read_engine_data()
		self._read_column_data()
		self._read_comment()
		return self._build_create_statement()


	def read(self,n, bt='little'): #int 不对外的, 但自己调用起来方便, 就不加_了.
		return int.from_bytes(self.f.read(n), bt)

	def read_format(self,ff,n):
		return struct.unpack(ff,self._read(n))

	def _read(self,n): #binary
		return self.f.read(n)

	def read_char(self,n): #char
		ff = f"{n}s"
		return struct.unpack(ff,self.f.read(n))[0].decode()


# for test
#filename = "/data/mysql_3308/mysqldata/db1/t1.frm"
aa = mysqlfrm()
aa.open(filename)
aa.DEBUG = True
print(aa.getddl())
