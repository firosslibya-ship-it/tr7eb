-- إنشاء قاعدة البيانات
CREATE DATABASE IF NOT EXISTS ctf_system CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE ctf_system;

-- جدول المستخدمين
CREATE TABLE users (
    id INT AUTO_INCREMENT PRIMARY KEY,
    military_id VARCHAR(4) UNIQUE NOT NULL,
    full_name VARCHAR(100) NOT NULL,
    password VARCHAR(255) NOT NULL,
    user_type ENUM('user', 'admin') DEFAULT 'user',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_login TIMESTAMP NULL,
    INDEX idx_military_id (military_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- جدول الحضور
CREATE TABLE attendance (
    id INT AUTO_INCREMENT PRIMARY KEY,
    user_id INT NOT NULL,
    attendance_date DATE NOT NULL,
    status ENUM('present', 'absent') NOT NULL,
    notes TEXT,
    recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    recorded_ip VARCHAR(45),
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
    UNIQUE KEY unique_attendance (user_id, attendance_date),
    INDEX idx_date (attendance_date),
    INDEX idx_user_date (user_id, attendance_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- جدول سجل العمليات (Logs)
CREATE TABLE activity_logs (
    id INT AUTO_INCREMENT PRIMARY KEY,
    user_id INT,
    action VARCHAR(50) NOT NULL,
    details TEXT,
    ip_address VARCHAR(45),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_user (user_id),
    INDEX idx_created (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- جدول إعدادات النظام
CREATE TABLE settings (
    id INT AUTO_INCREMENT PRIMARY KEY,
    setting_key VARCHAR(50) UNIQUE NOT NULL,
    setting_value TEXT,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- إدخال الإعدادات الافتراضية
INSERT INTO settings (setting_key, setting_value) VALUES
('work_days_per_month', '8'),
('full_salary', '700'),
('system_name', 'نظام الحضور والغياب - قوة مكافحة الإرهاب');

-- إدخال المستخدمين الافتراضيين
INSERT INTO users (military_id, full_name, password, user_type) VALUES
('ADMIN', 'المدير العام', '$2y$10$YourHashedPasswordHere', 'admin'), -- كلمة المرور: admin123
('1001', 'أحمد محمد', '$2y$10$AnotherHashedPassword', 'user'), -- كلمة المرور: 1234
('1002', 'خالد علي', '$2y$10$AnotherHashedPassword', 'user'); -- كلمة المرور: 1234

-- ملاحظة: لتوليد كلمات المرور المشفرة، استخدم:
-- password_hash('admin123', PASSWORD_DEFAULT)