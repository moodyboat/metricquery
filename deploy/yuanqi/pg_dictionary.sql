-- Source-owner dictionary for the HU synthetic lending domain.
COMMENT ON TABLE lending.loan_contract IS '贷款合同';
COMMENT ON TABLE lending.repayment IS '还款流水';
COMMENT ON COLUMN lending.loan_contract.contract_id IS '合同编号';
COMMENT ON COLUMN lending.loan_contract.org_code IS '经办机构代码';
COMMENT ON COLUMN lending.loan_contract.signed_on IS '签约日期';
COMMENT ON COLUMN lending.loan_contract.currency IS '币种';
COMMENT ON COLUMN lending.loan_contract.principal IS '签约本金，人民币元';
COMMENT ON COLUMN lending.loan_contract.updated_at IS '源端最后更新时间';
COMMENT ON COLUMN lending.repayment.payment_id IS '还款流水编号';
COMMENT ON COLUMN lending.repayment.contract_id IS '所属合同编号';
COMMENT ON COLUMN lending.repayment.paid_on IS '还款日期';
COMMENT ON COLUMN lending.repayment.amount IS '归还本金，人民币元';
COMMENT ON COLUMN lending.repayment.status IS 'BOOKED 为已入账，REVERSED 为冲正';
COMMENT ON COLUMN lending.repayment.updated_at IS '源端最后更新时间';
